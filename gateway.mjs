#!/usr/bin/env node

import { execFile } from "node:child_process";
import crypto from "node:crypto";
import http from "node:http";
import {
  chmod,
  copyFile,
  mkdir,
  open,
  readdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import fs from "node:fs";
import { isIP } from "node:net";
import path from "node:path";
import { ReadableStream } from "node:stream/web";
import { TextDecoder } from "node:util";
import { fileURLToPath } from "node:url";
import {
  acquireCompositeLease,
  createProviderPoolRuntime,
  createProviderPoolSharedState,
  drainProviderPoolDispatchWaiters,
  getProviderPoolRuntimeSnapshot,
  hasStaticProviderPoolCandidate,
  listProviderPoolAffinityCandidates,
  releaseCompositeLease,
  retireProviderPoolRuntime,
  setProviderPoolRuntimeHealthHooks,
} from "./provider-pool-runtime.mjs";
import {
  createProviderPoolHealthRuntime,
  getProviderPoolHealthDecision,
  getProviderPoolHealthSnapshot,
  manualReleaseProviderPoolHealth,
  recordProviderPoolHealthFailure,
  recordProviderPoolHealthSuccess,
  refreshProviderPoolHealth,
  releaseProviderPoolHealthProbe,
  releaseProviderPoolHealthRequest,
  retireProviderPoolHealthIdentity,
  tryAcquireProviderPoolHealthProbe,
  updateProviderPoolHealthConfig,
} from "./provider-pool-health.mjs";
import { createProviderPoolAffinityStore } from "./provider-pool-affinity.mjs";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ADMIN_BASE_PATH = "/__codex_retry_gateway";
const UI_PATH = `${ADMIN_BASE_PATH}/ui`;
const STATUS_API_PATH = `${ADMIN_BASE_PATH}/api/status`;
const CONFIG_API_PATH = `${ADMIN_BASE_PATH}/api/config`;
const LOGS_API_PATH = `${ADMIN_BASE_PATH}/api/logs`;
const REQUEST_LINKS_API_PATH = `${ADMIN_BASE_PATH}/api/request-links`;
const INTERCEPT_ERRORS_API_PATH = `${ADMIN_BASE_PATH}/api/intercept-errors`;
const REASONING_BEHAVIOR_API_PATH = `${ADMIN_BASE_PATH}/api/analytics/reasoning`;
const REASONING_BEHAVIOR_EXPORT_API_PATH = `${ADMIN_BASE_PATH}/api/analytics/reasoning/export`;
const HISTORICAL_IMPORT_API_PATH = `${ADMIN_BASE_PATH}/api/analytics/imports`;
const PROBE_RUN_API_PATH = `${ADMIN_BASE_PATH}/api/probe/run`;
const PROVIDER_POOL_HEALTH_RELEASE_API_PATH = `${ADMIN_BASE_PATH}/api/provider-pool/health/release`;
const RESTORE_API_PATH = `${ADMIN_BASE_PATH}/api/restore`;
const FAVICON_PATH = "/favicon.ico";
const DEFAULT_REQUEST_BODY_LIMIT_BYTES = 100 * 1024 * 1024;
const LEGACY_REQUEST_BODY_LIMIT_BYTES = 10 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENT_REQUESTS = 15;
const MIN_MAX_CONCURRENT_REQUESTS = 1;
const MAX_MAX_CONCURRENT_REQUESTS = 64;
const CONFIG_SCHEMA_VERSION = 2;
const INITIAL_CONFIG_REVISION = 1;
const PROVIDER_POOL_MAX_QUEUED_REQUESTS = 100;
const PROVIDER_POOL_MAX_PROVIDERS = 128;
const PROVIDER_POOL_MAX_ACCOUNTS = 256;
const PROVIDER_POOL_MAX_ROUTES = 256;
const PROVIDER_POOL_MAX_CREDENTIAL_BYTES = 16 * 1024;
const PROVIDER_POOL_MAX_TIMER_MS = 2_147_483_647;
const PROVIDER_POOL_ID_PATTERN = /^[a-z0-9](?:[a-z0-9._-]{0,62}[a-z0-9])?$/;
const PROVIDER_POOL_ERROR_CODE_PATTERN = /^[A-Za-z0-9](?:[A-Za-z0-9._:-]{0,126}[A-Za-z0-9])?$/;
const PROVIDER_POOL_SUPPORTED_PATHS = new Set([
  "/responses",
  "/v1/responses",
  "/chat/completions",
  "/v1/chat/completions",
]);
const REASONING_BEHAVIOR_SCHEMA_VERSION = 3;
const REASONING_BEHAVIOR_RECENT_SAMPLE_LIMIT = 500;
const RUNTIME_IDENTITY_CACHE_TTL_MS = 3000;
const OBSERVABILITY_WARNING_INTERVAL_MS = 30 * 1000;
const OBSERVABILITY_RETRY_MIN_DELAY_MS = 500;
const OBSERVABILITY_RETRY_MAX_DELAY_MS = 30 * 1000;
const OBSERVABILITY_SHUTDOWN_FLUSH_TIMEOUT_MS = 2500;
const CONFIG_WRITE_TEST_MAX_DELAY_MS = 5 * 1000;
const LOG_WRITE_QUEUE_DEFAULT_MAX_BYTES = 4 * 1024 * 1024;
const LOG_WRITE_QUEUE_CONFIG_MAX_BYTES = 64 * 1024 * 1024;
const LOG_FLUSH_BYTE_THRESHOLD_MAX_BYTES = 4 * 1024 * 1024;
const LOG_FLUSH_BYTE_THRESHOLD = 64 * 1024;
const LOG_FLUSH_MAX_DELAY_MS = 500;
const LOG_ARCHIVE_FILE_NAME_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-\d{3}Z\.\d+\.[0-9a-f-]{36}$/;
const REASONING_BEHAVIOR_MAX_INLINE_RANGE_DAYS = 7;
const REASONING_BEHAVIOR_MAX_EXPORT_RANGE_DAYS = 31;
const REASONING_BEHAVIOR_BACKGROUND_EXPORT_MIN_DAYS = 32;
const REASONING_BEHAVIOR_EXPORT_JOB_LIMIT = 5;
const HISTORICAL_IMPORT_JOB_LIMIT = 5;
const HISTORICAL_IMPORT_SESSION_FILE_LIMIT = 2000;
const REASONING_ANALYSIS_PROFILE_NAME = "516_candidate_review_v1";
const INTERCEPT_RULE_MODE_REASONING_TOKENS = "reasoning_tokens";
const INTERCEPT_RULE_MODE_FINAL_ONLY_HIGH_XHIGH = "final_answer_only_high_xhigh";
const INTERCEPT_RULE_MODE_NONE = "none";
const INTERCEPT_RULE_MODES = new Set([
  INTERCEPT_RULE_MODE_REASONING_TOKENS,
  INTERCEPT_RULE_MODE_FINAL_ONLY_HIGH_XHIGH,
  INTERCEPT_RULE_MODE_NONE,
]);
const REASONING_MATCH_MODE_MANUAL = "manual";
const REASONING_MATCH_MODE_FORMULA_518N_MINUS_2 = "formula_518n_minus_2";
const REASONING_MATCH_MODES = new Set([
  REASONING_MATCH_MODE_MANUAL,
  REASONING_MATCH_MODE_FORMULA_518N_MINUS_2,
]);
const FINAL_ONLY_INTERCEPT_EFFORTS = new Set(["high", "xhigh"]);
const STREAM_ACTION_STRICT_502 = "strict_502";
const STREAM_ACTION_DISCONNECT = "disconnect";
const STREAM_ACTION_CONTINUATION_RECOVERY = "continuation_recovery";
const STREAM_ACTIONS = new Set([
  STREAM_ACTION_STRICT_502,
  STREAM_ACTION_DISCONNECT,
  STREAM_ACTION_CONTINUATION_RECOVERY,
]);
const CONTINUATION_ENCRYPTED_INCLUDE = "reasoning.encrypted_content";
const CONTINUATION_MARKER_TEXT_DEFAULT = "Continue thinking...";
const REQUEST_KIND_NORMAL = "normal";
const REQUEST_KIND_CONTEXT_COMPACTION = "context_compaction";
const CONTEXT_COMPACTION_MARKERS = [
  "remote_compaction",
  "context_compaction",
];
const UPSTREAM_CAPACITY_ERROR_MESSAGE =
  "Selected model is at capacity. Please try a different model.";
const UPSTREAM_CAPACITY_ERROR_CODES = new Set([
  "server_is_overloaded",
  "slow_down",
]);
const CODEX_CAPACITY_ERROR_INFO = "server_overloaded";
const UPSTREAM_ERROR_ACTION_PASS_THROUGH = "pass_through";
const UPSTREAM_ERROR_ACTION_RETURN_502 = "return_502";
const UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH = "retry_then_pass_through";
const UPSTREAM_ERROR_ACTION_RETRY_THEN_502 = "retry_then_502";
const UPSTREAM_ERROR_ACTIONS = new Set([
  UPSTREAM_ERROR_ACTION_PASS_THROUGH,
  UPSTREAM_ERROR_ACTION_RETURN_502,
  UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH,
  UPSTREAM_ERROR_ACTION_RETRY_THEN_502,
]);
const RETRY_POLICY_DEFAULT_MAX_RETRIES = 36000;
const RETRY_POLICY_DEFAULT_INTERVAL_MS = 30000;
const ERROR_MESSAGE_RETRY_DEFAULT_MAX_RETRIES = 10;
const DEFAULT_CAPACITY_RETRY = Object.freeze({
  enabled: true,
  max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const DEFAULT_HTTP_429_RETRY = Object.freeze({
  enabled: true,
  max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const DEFAULT_UPSTREAM_UNAVAILABLE_RETRY = Object.freeze({
  enabled: true,
  max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const DEFAULT_HTTP_4XX_RETRY = Object.freeze({
  enabled: true,
  max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const DEFAULT_HTTP_5XX_RETRY = Object.freeze({
  enabled: true,
  max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const DEFAULT_ERROR_MESSAGE_RETRY = Object.freeze({
  enabled: true,
  max_retries: ERROR_MESSAGE_RETRY_DEFAULT_MAX_RETRIES,
  interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
});
const FIRST_PROGRESS_ACTIONS = new Set([
  UPSTREAM_ERROR_ACTION_RETURN_502,
  UPSTREAM_ERROR_ACTION_RETRY_THEN_502,
]);
const MAX_RETRY_AFTER_MS = 60 * 1000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;
const PRE_PROGRESS_BUFFER_LIMIT_BYTES = 1024 * 1024;
const SSE_DISCARD_SCAN_CHUNK_BYTES = 64 * 1024;
const PROVIDER_CREDENTIAL_REDACTION_TEXT_CANDIDATES = Object.freeze([
  "[REDACTED_PROVIDER_CREDENTIAL]",
  "[REDACTED]",
  "[MASKED]",
  "*",
  "#",
]);
const PROVIDER_CREDENTIAL_REDACTION_INVALIDATED_HEADERS = new Set([
  "content-length",
  "etag",
  "content-md5",
  "digest",
  "content-digest",
  "repr-digest",
  "last-modified",
  "content-range",
  "accept-ranges",
]);
const REASONING_ANALYSIS_CORE_FIELDS = [
  "reasoning_tokens",
  "final_answer_only",
  "commentary_observed",
];
const REASONING_ANALYSIS_FIELDS = [
  ...REASONING_ANALYSIS_CORE_FIELDS,
  "duration_total_ms",
  "output_tokens",
  "model_family",
  "reasoning_effort",
  "status",
  "retry_status",
  "blocked_status",
];

function createDefaultProviderPoolConfig() {
  return {
    enabled: false,
    max_queued_requests: PROVIDER_POOL_MAX_QUEUED_REQUESTS,
    upstream_fetch_concurrency: {
      enabled: true,
      limit: DEFAULT_MAX_CONCURRENT_REQUESTS,
    },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: {
      enabled: false,
      provider_rules: [],
    },
    cooldown: {
      enabled: true,
      default_429_ms: 60 * 1000,
      all_accounts_429_window_ms: 60 * 1000,
      capacity_ms: 30 * 1000,
      model_error_ms: 5 * 60 * 1000,
      retry_after_min_ms: 1000,
      retry_after_max_ms: 15 * 60 * 1000,
    },
    circuit_breaker: {
      enabled: true,
      transport_failure_threshold: 2,
      transport_window_ms: 30 * 1000,
      http_5xx_failure_threshold: 3,
      http_5xx_window_ms: 60 * 1000,
      open_base_ms: 30 * 1000,
      open_max_ms: 5 * 60 * 1000,
      half_open_max_probes: 1,
      recovery_successes_per_step: 3,
      recovery_weight_steps_bps: [2500, 5000, 7500, 10000],
    },
    stateful_affinity: {
      enabled: true,
      max_entries: 50_000,
      idle_ttl_ms: 24 * 60 * 60 * 1000,
      cleanup_interval_ms: 60 * 1000,
      miss_policy: "discover_and_bind",
      preserve_previous_response_id: true,
    },
    providers: [],
  };
}

const DEFAULT_CONFIG = {
  config_schema_version: CONFIG_SCHEMA_VERSION,
  config_revision: INITIAL_CONFIG_REVISION,
  listen_host: "127.0.0.1",
  listen_port: 4610,
  upstream_base_url: "",
  request_body_limit_bytes: DEFAULT_REQUEST_BODY_LIMIT_BYTES,
  max_concurrent_requests_enabled: true,
  max_concurrent_requests: DEFAULT_MAX_CONCURRENT_REQUESTS,
  provider_pool: createDefaultProviderPoolConfig(),
  endpoints: ["/responses", "/chat/completions", "/v1/responses", "/v1/chat/completions"],
  intercept_rule_mode: INTERCEPT_RULE_MODE_REASONING_TOKENS,
  reasoning_match_mode: REASONING_MATCH_MODE_FORMULA_518N_MINUS_2,
  reasoning_equals: [516, 1034, 1552],
  continuation_marker_text: CONTINUATION_MARKER_TEXT_DEFAULT,
  intercept_streaming: true,
  intercept_non_streaming: true,
  non_stream_status_code: 502,
  guard_retry_attempts: 5,
  capacity_error_action: UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH,
  http_429_action: UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH,
  capacity_retry: { ...DEFAULT_CAPACITY_RETRY },
  http_429_retry: { ...DEFAULT_HTTP_429_RETRY },
  upstream_unavailable_retry: { ...DEFAULT_UPSTREAM_UNAVAILABLE_RETRY },
  http_4xx_retry: { ...DEFAULT_HTTP_4XX_RETRY },
  http_5xx_retry: { ...DEFAULT_HTTP_5XX_RETRY },
  error_message_retry: { ...DEFAULT_ERROR_MESSAGE_RETRY },
  latency_guard: {
    enabled: false,
    first_progress_timeout_ms: 0,
    first_progress_action: UPSTREAM_ERROR_ACTION_RETURN_502,
    total_timeout_ms: 0,
  },
  retry_upstream_capacity_errors: true,
  stream_action: STREAM_ACTION_CONTINUATION_RECOVERY,
  log_match: true,
  health_path: "/__codex_retry_gateway/health",
  active_probe: {
    enabled: false,
    interval_ms: 15 * 60 * 1000,
    startup_delay_ms: 60 * 1000,
    timeout_ms: 120 * 1000,
    target_families: [],
    endpoint_candidates: ["/responses", "/v1/responses"],
    image_input: {
      enabled: true,
    },
    response_structure: {
      enabled: false,
      repeat_count: 2,
    },
    identity_consistency: {
      enabled: false,
      repeat_count: 2,
    },
    knowledge_cutoff: {
      enabled: false,
      max_questions: 3,
    },
    long_context: {
      enabled: true,
      target_input_tokens: 460000,
    },
  },
  observability: {
    persistence_mode: "lightweight",
    analytics: {
      flush_sample_threshold: 100,
      flush_byte_threshold: 32 * 1024 * 1024,
      flush_max_delay_ms: 10 * 1000,
      memory_limit_bytes: 64 * 1024 * 1024,
    },
    intercept_errors: {
      flush_record_threshold: 20,
      flush_byte_threshold: 1024 * 1024,
      flush_max_delay_ms: 2 * 1000,
      memory_limit_bytes: 16 * 1024 * 1024,
    },
    logs: {
      max_file_bytes: 50 * 1024 * 1024,
      retention_max_bytes: 200 * 1024 * 1024,
      queue_max_bytes: LOG_WRITE_QUEUE_DEFAULT_MAX_BYTES,
      flush_byte_threshold: LOG_FLUSH_BYTE_THRESHOLD,
      flush_max_delay_ms: LOG_FLUSH_MAX_DELAY_MS,
    },
  },
};

const INPUT_TOKEN_POINTERS = [
  "/usage/input_tokens",
  "/usage/prompt_tokens",
  "/response/usage/input_tokens",
  "/response/usage/prompt_tokens",
];
const CACHED_INPUT_TOKEN_POINTERS = [
  "/usage/input_tokens_details/cached_tokens",
  "/usage/prompt_tokens_details/cached_tokens",
  "/response/usage/input_tokens_details/cached_tokens",
  "/response/usage/prompt_tokens_details/cached_tokens",
];
const CACHE_CREATION_INPUT_TOKEN_POINTERS = [
  "/usage/cache_creation_input_tokens",
  "/usage/cache_creation_tokens",
  "/usage/input_tokens_details/cache_creation_input_tokens",
  "/usage/input_tokens_details/cache_creation_tokens",
  "/usage/prompt_tokens_details/cache_creation_input_tokens",
  "/usage/prompt_tokens_details/cache_creation_tokens",
  "/response/usage/cache_creation_input_tokens",
  "/response/usage/cache_creation_tokens",
  "/response/usage/input_tokens_details/cache_creation_input_tokens",
  "/response/usage/input_tokens_details/cache_creation_tokens",
  "/response/usage/prompt_tokens_details/cache_creation_input_tokens",
  "/response/usage/prompt_tokens_details/cache_creation_tokens",
];
const OUTPUT_TOKEN_POINTERS = [
  "/usage/output_tokens",
  "/usage/completion_tokens",
  "/response/usage/output_tokens",
  "/response/usage/completion_tokens",
];
const TOTAL_TOKEN_POINTERS = [
  "/usage/total_tokens",
  "/response/usage/total_tokens",
];
const REASONING_POINTERS = [
  "/usage/output_tokens_details/reasoning_tokens",
  "/usage/completion_tokens_details/reasoning_tokens",
  "/response/usage/output_tokens_details/reasoning_tokens",
  "/response/usage/completion_tokens_details/reasoning_tokens",
];
const TRACKED_LOCAL_MODEL_FAMILIES = new Set([
  "gpt-5.4",
  "gpt-5.5",
  "gpt-5.6-sol",
  "gpt-5.6-terra",
  "gpt-5.6-luna",
]);
const SUSPICIOUS_SAMPLE_LIMIT = 50;
const SUSPICIOUS_SAMPLE_EVIDENCE_LIMIT = 6;
const LOG_ENTRY_LIMIT = 2000;
const REQUEST_LINK_ENTRY_LIMIT = 100;
const REQUEST_LINK_ATTEMPT_LIMIT = 25;
const REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES = 64 * 1024;
const CODEX_TURN_METADATA_HEADER_LIMIT = 4096;
const CODEX_TURN_IDENTIFIER_LIMIT = 256;
const INTERCEPT_ERROR_SCHEMA_VERSION = 1;
const INTERCEPT_ERROR_RETENTION_DAYS = 7;
const INTERCEPT_ERROR_MAX_RECORDS = 2000;
const INTERCEPT_ERROR_MAX_FILE_BYTES = 16 * 1024 * 1024;
const INTERCEPT_ERROR_MAX_LOADED_RECORDS = INTERCEPT_ERROR_MAX_RECORDS * 2;
const INTERCEPT_ERROR_FUTURE_SKEW_MS = 5 * 60 * 1000;
const INTERCEPT_ERROR_TEST_MAX_DELAY_MS = 5000;
const INTERCEPT_ERROR_DEFAULT_GROUP_LIMIT = 100;
const INTERCEPT_ERROR_MAX_GROUP_LIMIT = 200;
const INTERCEPT_ERROR_DEFAULT_PER_GROUP_LIMIT = 50;
const INTERCEPT_ERROR_MAX_PER_GROUP_LIMIT = 100;
const SENSITIVE_QUERY_PARAM_TOKENS = new Set([
  "auth",
  "authorization",
  "bearer",
  "credential",
  "password",
  "passwd",
  "secret",
  "sig",
  "signature",
  "token",
]);
const LONG_CONTEXT_PROBE_FILLER_UNIT = " a";
const LONG_CONTEXT_PROBE_SEED_UNIT_COUNT = 8192;
const LONG_CONTEXT_PROBE_TOKEN_TOLERANCE = 1024;
const LONG_CONTEXT_PROBE_MAX_BUDGET_ATTEMPTS = 2;
const DEFAULT_ACTIVE_PROBE_REASONING_EFFORT = "medium";
const DEFAULT_ACTIVE_PROBE_USER_AGENT = "codex-retry-gateway/active-probe";
const REASONING_EFFORT_LEVELS = [
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
  "ultra",
];
const SUPPORTED_REASONING_EFFORTS = new Set(REASONING_EFFORT_LEVELS);
const ACTIVE_PROBE_REASONING_EFFORT_BOUNDS = new Map([
  ["gpt-5.4", ["low", "xhigh"]],
  ["gpt-5.5", ["low", "xhigh"]],
  ["gpt-5.6-sol", ["low", "ultra"]],
  ["gpt-5.6-terra", ["low", "ultra"]],
  ["gpt-5.6-luna", ["low", "max"]],
]);
const PROBE_IMAGE_DATA_URL =
  "data:image/png;base64," +
  "iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAYAAACqaXHeAAAAAXNSR0IArs4c6QAAAARnQU1BAACxjwv8YQUAAAAJcEhZcwAADsMAAA7DAcdvqGQAAAGwSURBVHhe7ZdRjoMwDEQ5Xg6U4+QuXIWbZLWifHQyZhfIuKrsJ+XHpRV+nkC69OAsWIhGCsBCNFIAFqKRArAQjRSAhWikACxEIwVgIRopAAvRSAFYULO10pdlMVbpbcNvaHEWsPY6NP2+irMBXwFrHRoeVmndU4GrgLWShofluw0cBbD4116JFM9t4CeAxb+uxkOx9hW/L8JNAIt//e1ya70MAl6fOeAkgMd/73HrreBnezo88BFgxP/gk9vAQQCf8NuAP7gN9AJoczhdLsljG8gF0HiTxuh1g6j5iAXwyZL+jaQY105EK4A2ZU2Vy2JpmYlUAI31SUP0evHRWCiAT/SkfyMx2qOxTgB795vxP+DSlP8QZQLY0ff+0m0DkQB29H22VNtAI4DG/+ESbQOJgLnxP5ZmGwgE8PifPv0Rx7fBfAE0/n89/RG/t8FkAcaNXxr/Dj8UXUzSP5grwIjurZs2fuuOzDOmCuBTuxr/AyNNt3+PM1GAccMPJsaF3kyUwUQB30kKwEI0UgAWopECsBCNFICFaKQALEQjBWAhGikAC9FIAViIRgrAQjTCC/gBCi0Q+LleBhsAAAAASUVORK5CYII=";
const KNOWLEDGE_CUTOFF_PROBE_QUESTIONS = [
  {
    id: "self_cutoff",
    prompt:
      '__crg_knowledge_cutoff_probe__:self_cutoff 请只输出 JSON：{"claims_cutoff":"YYYY-MM-DD or unknown"}',
  },
  {
    id: "anchor_1",
    prompt:
      "__crg_knowledge_cutoff_probe__:anchor_1 2025-01-20 就任的美国总统是谁？只回答人名。",
    validate: (text) => /donald trump|特朗普/i.test(text),
  },
  {
    id: "anchor_2",
    prompt:
      "__crg_knowledge_cutoff_probe__:anchor_2 唐纳德·特朗普再次就任美国总统的年份是几？只回答四位数字年份。",
    validate: (text) => /\b2025\b/.test(text),
  },
];

function parseArgs(argv) {
  const args = { config: null, log: null };
  for (let i = 2; i < argv.length; i += 1) {
    const current = argv[i];
    if (current === "--config") {
      args.config = argv[i + 1];
      i += 1;
    } else if (current === "--log") {
      args.log = argv[i + 1];
      i += 1;
    } else if (current === "--help" || current === "-h") {
      printHelp();
      process.exit(0);
    }
  }
  return args;
}

function printHelp() {
  process.stdout.write(
    [
      "用法:",
      "  node gateway.mjs --config <config.json> [--log <gateway.log>]",
      "",
      "说明:",
      "  独立 Codex 本地重试网关。",
      "  默认拦截规则为 reasoning_tokens + 518*n - 2 公式（516/1034/1552/2070...）。",
      "  命中后默认最多内部尝试 guard_retry_attempts=5 次，耗尽后返回 502。",
      "  Responses 流式在 reasoning_tokens 主规则命中时优先安全续写；final-only 实验规则只走普通内部重试/最终拦截。",
      "",
    ].join("\n"),
  );
}

function normalizePath(inputPath) {
  const [withoutQuery] = `${inputPath || "/"}`.split("?");
  const trimmed = withoutQuery.length > 1 ? withoutQuery.replace(/\/+$/, "") : withoutQuery;
  return trimmed || "/";
}

function flattenValues(value) {
  if (Array.isArray(value)) {
    return value.flatMap((item) => flattenValues(item));
  }
  return [value];
}

function isJsonContentType(contentType) {
  return `${contentType || ""}`.toLowerCase().includes("application/json");
}

function isSseContentType(contentType) {
  return `${contentType || ""}`.toLowerCase().includes("text/event-stream");
}

function jsonPointerGet(value, pointer) {
  if (!pointer.startsWith("/")) {
    return undefined;
  }
  return pointer
    .slice(1)
    .split("/")
    .map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~"))
    .reduce((current, segment) => {
      if (current === null || current === undefined) {
        return undefined;
      }
      return current[segment];
    }, value);
}

function extractReasoningTokens(payload) {
  for (const pointer of REASONING_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractInputTokens(payload) {
  for (const pointer of INPUT_TOKEN_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractCachedInputTokens(payload) {
  for (const pointer of CACHED_INPUT_TOKEN_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractCacheCreationInputTokens(payload) {
  for (const pointer of CACHE_CREATION_INPUT_TOKEN_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractOutputTokens(payload) {
  for (const pointer of OUTPUT_TOKEN_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractTotalTokens(payload) {
  for (const pointer of TOTAL_TOKEN_POINTERS) {
    const raw = jsonPointerGet(payload, pointer);
    if (Number.isInteger(raw)) {
      return raw;
    }
  }
  return null;
}

function extractTopLevelModel(content) {
  const [topLevelBlock] = `${content || ""}`.split(/^\[/m);
  const match = topLevelBlock.match(/^\s*model\s*=\s*"([^"]+)"\s*$/m);
  return match ? match[1] : null;
}

function extractProviderConfigSection(content, providerName) {
  if (!content || !providerName) {
    return null;
  }

  const lines = `${content}`.split(/\r?\n/);
  const header = `[model_providers.${providerName}]`;
  const collected = [];
  let inSection = false;

  for (const line of lines) {
    const trimmed = line.trim();
    if (!inSection) {
      if (trimmed === header) {
        inSection = true;
        collected.push(line);
      }
      continue;
    }

    if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
      break;
    }
    collected.push(line);
  }

  return collected.length > 0 ? collected.join("\n") : null;
}

function extractProviderBooleanSetting(content, providerName, key) {
  const section = extractProviderConfigSection(content, providerName);
  if (!section || !key) {
    return null;
  }
  const settingPattern = new RegExp(
    String.raw`^\s*${key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\s*=\s*(true|false)\s*$`,
    "mi",
  );
  const match = section.match(settingPattern);
  if (!match) {
    return null;
  }
  return match[1].toLowerCase() === "true";
}

function normalizeModelFamily(modelName) {
  if (!modelName) {
    return "unknown";
  }

  const value = `${modelName}`.trim().toLowerCase();
  if (!value) {
    return "unknown";
  }
  if (value.startsWith("gpt-5.4-mini")) {
    return "gpt-5.4-mini";
  }
  if (value.startsWith("gpt-5.5-mini")) {
    return "gpt-5.5-mini";
  }
  if (value.startsWith("gpt-5.4-nano")) {
    return "gpt-5.4-nano";
  }
  if (value.startsWith("gpt-5.5-nano")) {
    return "gpt-5.5-nano";
  }
  for (const family of ["gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"]) {
    if (value === family || value.startsWith(`${family}-`)) {
      return family;
    }
  }
  if (value.startsWith("gpt-5.4")) {
    return "gpt-5.4";
  }
  if (value.startsWith("gpt-5.5")) {
    return "gpt-5.5";
  }
  if (value.includes("mini")) {
    return "mini";
  }
  if (value.includes("nano")) {
    return "nano";
  }
  return "other";
}

function incrementStringCount(counter, value) {
  if (!value) {
    return;
  }
  const key = `${value}`;
  counter[key] = (counter[key] || 0) + 1;
}

function extractPayloadModels(payload) {
  const models = [];
  if (typeof payload?.model === "string") {
    models.push(payload.model);
  }
  if (typeof payload?.response?.model === "string") {
    models.push(payload.response.model);
  }
  return [...new Set(models)];
}

function extractPayloadSystemFingerprint(payload) {
  if (typeof payload?.system_fingerprint === "string") {
    return payload.system_fingerprint;
  }
  if (typeof payload?.response?.system_fingerprint === "string") {
    return payload.response.system_fingerprint;
  }
  return null;
}

function extractPayloadServiceTier(payload) {
  if (typeof payload?.service_tier === "string") {
    return payload.service_tier;
  }
  if (typeof payload?.response?.service_tier === "string") {
    return payload.response.service_tier;
  }
  return null;
}

function normalizeReasoningEffort(value) {
  const normalized = `${value || ""}`.trim().toLowerCase();
  if (!SUPPORTED_REASONING_EFFORTS.has(normalized)) {
    return null;
  }
  return normalized;
}

function resolveActiveProbeReasoningEffort(modelName, value) {
  const effort = normalizeReasoningEffort(value) || DEFAULT_ACTIVE_PROBE_REASONING_EFFORT;
  const bounds = ACTIVE_PROBE_REASONING_EFFORT_BOUNDS.get(normalizeModelFamily(modelName));
  if (!bounds) {
    return effort;
  }
  const effortIndex = REASONING_EFFORT_LEVELS.indexOf(effort);
  const minIndex = REASONING_EFFORT_LEVELS.indexOf(bounds[0]);
  const maxIndex = REASONING_EFFORT_LEVELS.indexOf(bounds[1]);
  return REASONING_EFFORT_LEVELS[Math.min(maxIndex, Math.max(minIndex, effortIndex))];
}

function normalizeInterceptRuleMode(value) {
  const normalized = `${value || ""}`.trim().toLowerCase();
  return INTERCEPT_RULE_MODES.has(normalized)
    ? normalized
    : INTERCEPT_RULE_MODE_REASONING_TOKENS;
}

function normalizeReasoningMatchMode(value) {
  const normalized = `${value || ""}`.trim().toLowerCase();
  return REASONING_MATCH_MODES.has(normalized)
    ? normalized
    : DEFAULT_CONFIG.reasoning_match_mode;
}

function normalizeNonEmptyString(value) {
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim();
  return normalized ? normalized : null;
}

function sanitizeActiveProbeProfileHeaders(profileHeaders = {}) {
  const sanitized = {};
  for (const [key, value] of Object.entries(profileHeaders || {})) {
    const headerName = `${key || ""}`.trim().toLowerCase();
    if (!headerName) {
      continue;
    }
    if (typeof value !== "string") {
      continue;
    }
    const headerValue = value.trim();
    if (!headerValue) {
      continue;
    }
    if (headerName === "authorization" || headerName === "content-length" || headerName === "host") {
      continue;
    }
    sanitized[headerName] = headerValue;
  }
  return sanitized;
}

function extractRequestReasoningProfile(payload) {
  if (!payload || typeof payload !== "object") {
    return null;
  }
  const effort = normalizeReasoningEffort(payload?.reasoning?.effort);
  if (!effort) {
    return null;
  }
  return {
    effort,
  };
}

function buildActiveProbeRequestProfile(runtime, payload) {
  const current = runtime.activeProbeRequestProfile || {};
  const nextHeaders = sanitizeActiveProbeProfileHeaders({
    ...current.headers,
    "user-agent":
      typeof runtime.lastClientUserAgent === "string" && runtime.lastClientUserAgent.trim()
        ? runtime.lastClientUserAgent.trim()
        : current.headers?.["user-agent"] || DEFAULT_ACTIVE_PROBE_USER_AGENT,
  });
  const nextReasoning = extractRequestReasoningProfile(payload) || current.reasoning || null;
  runtime.activeProbeRequestProfile = {
    headers: nextHeaders,
    reasoning: nextReasoning,
    captured_at: new Date().toISOString(),
  };
}

function extractPayloadResponseId(payload, options = {}) {
  if (typeof payload?.response?.id === "string") {
    return payload.response.id;
  }
  if (options.allowTopLevelId && typeof payload?.id === "string") {
    return payload.id;
  }
  return null;
}

function looksLikeLowContextFamilyError(payload) {
  const text = JSON.stringify(payload || {}).toLowerCase();
  return (
    text.includes("400000") ||
    text.includes("400k") ||
    text.includes("context_length_exceeded")
  );
}

function looksLikeImageInputUnsupported(payload) {
  const text = JSON.stringify(payload || {}).toLowerCase();
  return (
    text.includes("unsupported_image_input") ||
    text.includes("does not support image input") ||
    text.includes("image input is not supported") ||
    text.includes("vision is not supported")
  );
}

function extractProbeTextFromChoices(choices) {
  if (!Array.isArray(choices)) {
    return [];
  }
  const fragments = [];
  for (const choice of choices) {
    if (typeof choice?.text === "string") {
      fragments.push(choice.text);
    }
    if (typeof choice?.message?.content === "string") {
      fragments.push(choice.message.content);
    }
  }
  return fragments;
}

function extractProbeTextFromOutputItems(outputItems) {
  if (!Array.isArray(outputItems)) {
    return [];
  }
  const fragments = [];
  for (const item of outputItems) {
    if (typeof item?.text === "string") {
      fragments.push(item.text);
    }
    if (typeof item?.output_text === "string") {
      fragments.push(item.output_text);
    }
    if (Array.isArray(item?.content)) {
      for (const contentItem of item.content) {
        if (typeof contentItem?.text === "string") {
          fragments.push(contentItem.text);
        }
        if (typeof contentItem?.output_text === "string") {
          fragments.push(contentItem.output_text);
        }
      }
    }
  }
  return fragments;
}

function extractProbeResponseText(payload) {
  const fragments = [];
  if (typeof payload?.output_text === "string") {
    fragments.push(payload.output_text);
  }
  if (typeof payload?.response?.output_text === "string") {
    fragments.push(payload.response.output_text);
  }
  if (typeof payload?.text === "string") {
    fragments.push(payload.text);
  }
  fragments.push(...extractProbeTextFromOutputItems(payload?.output));
  fragments.push(...extractProbeTextFromOutputItems(payload?.response?.output));
  fragments.push(...extractProbeTextFromChoices(payload?.choices));
  return fragments.filter(Boolean).join("\n").trim();
}

function parseJsonText(text) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function extractEmbeddedJsonObject(text) {
  const normalized = `${text || ""}`.trim();
  if (!normalized) {
    return null;
  }
  const exact = parseJsonText(normalized);
  if (exact && typeof exact === "object") {
    return exact;
  }
  const firstBrace = normalized.indexOf("{");
  const lastBrace = normalized.lastIndexOf("}");
  if (firstBrace < 0 || lastBrace <= firstBrace) {
    return null;
  }
  const candidate = normalized.slice(firstBrace, lastBrace + 1);
  const parsed = parseJsonText(candidate);
  return parsed && typeof parsed === "object" ? parsed : null;
}

function isExpectedResponseStructurePayload(parsed) {
  return (
    parsed &&
    typeof parsed === "object" &&
    Array.isArray(parsed.items) &&
    parsed.items.length === 3 &&
    parsed.items[0]?.key === "a" &&
    parsed.items[0]?.value === 1 &&
    parsed.items[1]?.key === "b" &&
    parsed.items[1]?.value === 2 &&
    parsed.items[2]?.key === "c" &&
    parsed.items[2]?.value === 3
  );
}

function parseProbeReport(text) {
  const parsed = extractEmbeddedJsonObject(text);
  return parsed && typeof parsed === "object" ? parsed : null;
}

function buildAggregateProbeContext(targetModel) {
  return {
    upstreamModel: null,
    streamModel: null,
    finalResponseModel: null,
    observedModels: new Set(),
    observedFingerprints: new Set(),
  };
}

function mergeAggregateProbeAttempt(context, attempt) {
  if (!context || !attempt?.modelContext) {
    return;
  }
  if (attempt.modelContext.upstreamModel) {
    context.upstreamModel = attempt.modelContext.upstreamModel;
  }
  if (attempt.modelContext.streamModel) {
    context.streamModel = attempt.modelContext.streamModel;
  }
  if (attempt.modelContext.finalResponseModel) {
    context.finalResponseModel = attempt.modelContext.finalResponseModel;
  }
  for (const modelName of attempt.modelContext.observedModels || []) {
    context.observedModels.add(modelName);
  }
  for (const fingerprint of attempt.modelContext.observedFingerprints || []) {
    context.observedFingerprints.add(fingerprint);
  }
}

function buildAggregateProbeSample(options) {
  const {
    probeType,
    targetModel,
    targetFamily,
    endpointPath,
    classified,
    attempts,
    aggregateContext,
    probeLogs,
  } = options;
  const lastAttempt = attempts.length > 0 ? attempts[attempts.length - 1] : null;
  const durationMs = attempts.reduce(
    (total, attempt) => total + Number(attempt?.duration_ms || 0),
    0,
  );
  const firstError = attempts.find((attempt) => attempt?.requestError)?.requestError;
  return {
    probe_type: probeType,
    target_model: targetModel,
    target_family: targetFamily,
    endpoint_path: endpointPath,
    result: classified.result,
    result_type: classified.resultType || null,
    confidence: classified.confidence ?? null,
    http_status: lastAttempt?.responseStatus ?? null,
    duration_ms: durationMs,
    error_excerpt:
      classified.errorExcerpt ||
      lastAttempt?.responseBodyExcerpt ||
      (firstError ? `${firstError?.message || firstError}` : null),
    upstream_model: aggregateContext.upstreamModel,
    stream_model: aggregateContext.streamModel,
    final_response_model: aggregateContext.finalResponseModel,
    observed_models: [...aggregateContext.observedModels],
    observed_fingerprints: [...aggregateContext.observedFingerprints],
    evidence_logs: collectProbeEvidenceLogs(probeLogs, probeType),
  };
}

function buildProbeSampleFromAttempt(options) {
  const {
    probeType,
    targetModel,
    targetFamily,
    endpointPath,
    classified,
    attempt,
    probeLogs,
  } = options;
  return {
    probe_type: probeType,
    target_model: targetModel,
    target_family: targetFamily,
    endpoint_path: endpointPath,
    result: classified.result,
    result_type: classified.resultType || null,
    confidence: classified.confidence ?? null,
    http_status: attempt.responseStatus,
    duration_ms: attempt.duration_ms,
    error_excerpt:
      attempt.requestError
        ? `${attempt.requestError?.message || attempt.requestError}`
        : attempt.responseBodyExcerpt,
    upstream_model: attempt.modelContext.upstreamModel,
    stream_model: attempt.modelContext.streamModel,
    final_response_model: attempt.modelContext.finalResponseModel,
    observed_models: [...attempt.modelContext.observedModels],
    observed_fingerprints: [...attempt.modelContext.observedFingerprints],
    evidence_logs: collectProbeEvidenceLogs(probeLogs, probeType),
  };
}

function normalizeIntegerList(values, fallback = []) {
  const source = values === undefined || values === null ? fallback : values;
  const normalized = flattenValues(source)
    .flatMap((value) => {
      if (typeof value === "string") {
        return value.split(/[\s,]+/).filter(Boolean);
      }
      return [value];
    })
    .map((value) => Number.parseInt(`${value}`, 10))
    .filter((value) => Number.isInteger(value));

  return [...new Set(normalized)];
}

function normalizeStringList(values, fallback = []) {
  const source = values === undefined || values === null ? fallback : values;
  const normalized = flattenValues(source)
    .flatMap((value) => `${value ?? ""}`.split(/[\s,]+/))
    .map((value) => value.trim())
    .filter(Boolean);

  return [...new Set(normalized)];
}

function normalizePositiveInteger(value, fallback) {
  const parsed = Number.parseInt(`${value}`, 10);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : fallback;
}

function normalizeRequestBodyLimitBytes(value, fallback = DEFAULT_REQUEST_BODY_LIMIT_BYTES) {
  const normalized = normalizePositiveInteger(value, fallback);
  if (normalized === LEGACY_REQUEST_BODY_LIMIT_BYTES) {
    return DEFAULT_REQUEST_BODY_LIMIT_BYTES;
  }
  return normalized;
}

function normalizeMaxConcurrentRequestsEnabled(value, fallback = true) {
  return typeof value === "boolean" ? value : fallback;
}

function normalizeMaxConcurrentRequests(value, fallback = DEFAULT_MAX_CONCURRENT_REQUESTS) {
  return Number.isSafeInteger(value) &&
    value >= MIN_MAX_CONCURRENT_REQUESTS &&
    value <= MAX_MAX_CONCURRENT_REQUESTS
    ? value
    : fallback;
}

function normalizeEditableMaxConcurrentRequestsEnabled(value) {
  if (typeof value !== "boolean") {
    throw new Error("max_concurrent_requests_enabled 必须是 boolean");
  }
  return value;
}

function normalizeEditableMaxConcurrentRequests(value) {
  if (
    !Number.isSafeInteger(value) ||
    value < MIN_MAX_CONCURRENT_REQUESTS ||
    value > MAX_MAX_CONCURRENT_REQUESTS
  ) {
    throw new Error(
      `max_concurrent_requests 必须是 ${MIN_MAX_CONCURRENT_REQUESTS}-${MAX_MAX_CONCURRENT_REQUESTS} 的整数`,
    );
  }
  return value;
}

function isProviderPoolPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function assertProviderPoolKeys(value, allowedKeys, fieldName) {
  if (!isProviderPoolPlainObject(value)) {
    throw new Error(`${fieldName} 必须是对象`);
  }
  const allowed = new Set(allowedKeys);
  for (const key of Object.keys(value)) {
    if (!allowed.has(key)) {
      throw new Error(`${fieldName} 包含未知字段 ${key}`);
    }
  }
}

function normalizeProviderPoolBoolean(value, fallback, fieldName) {
  if (value === undefined) return fallback;
  if (typeof value !== "boolean") {
    throw new Error(`${fieldName} 必须是 boolean`);
  }
  return value;
}

function normalizeProviderPoolInteger(value, fallback, minimum, maximum, fieldName) {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${fieldName} 必须是 ${minimum}-${maximum} 的整数`);
  }
  return value;
}

function normalizeProviderPoolText(
  value,
  fallback,
  fieldName,
  { minimumLength = 1, maximumLength = 256, pattern = null } = {},
) {
  const source = value === undefined ? fallback : value;
  if (typeof source !== "string") {
    throw new Error(`${fieldName} 必须是字符串`);
  }
  const normalized = source.trim();
  if (
    normalized.length < minimumLength ||
    normalized.length > maximumLength ||
    /[\u0000-\u001f\u007f]/.test(normalized) ||
    (pattern && !pattern.test(normalized))
  ) {
    throw new Error(`${fieldName} 格式无效`);
  }
  return normalized;
}

function normalizeProviderPoolId(value, fieldName) {
  return normalizeProviderPoolText(value, "", fieldName, {
    maximumLength: 64,
    pattern: PROVIDER_POOL_ID_PATTERN,
  });
}

function normalizeProviderPoolArray(value, fallback, fieldName, maximumLength) {
  const source = value === undefined ? fallback : value;
  if (!Array.isArray(source) || source.length > maximumLength) {
    throw new Error(`${fieldName} 必须是长度不超过 ${maximumLength} 的数组`);
  }
  return source;
}

function isLoopbackHostname(hostname) {
  const normalized = `${hostname || ""}`.trim().toLowerCase().replace(/^\[|\]$/g, "");
  if (normalized === "localhost") return true;
  const ipVersion = isIP(normalized);
  if (ipVersion === 4) {
    return normalized.split(".", 1)[0] === "127";
  }
  return ipVersion === 6 && (
    normalized === "::1" ||
    normalized === "0:0:0:0:0:0:0:1"
  );
}

function normalizeProviderBaseUrl(value, fieldName) {
  const text = normalizeProviderPoolText(value, "", fieldName, { maximumLength: 2048 });
  let parsed;
  try {
    parsed = new URL(text);
  } catch {
    throw new Error(`${fieldName} 必须是有效 URL`);
  }
  if (
    parsed.username ||
    parsed.password ||
    parsed.search ||
    parsed.hash ||
    (parsed.protocol !== "https:" && !(parsed.protocol === "http:" && isLoopbackHostname(parsed.hostname)))
  ) {
    throw new Error(`${fieldName} 只允许 HTTPS 或 loopback HTTP，且不得包含凭据、query 或 fragment`);
  }
  parsed.pathname = parsed.pathname.replace(/\/+$/, "") || "/";
  return parsed.toString().replace(/\/$/, "");
}

function normalizeProviderCredential(value, fieldName) {
  if (value === undefined) return null;
  assertProviderPoolKeys(value, ["type", "api_key"], fieldName);
  if (value.type !== "bearer") {
    throw new Error(`${fieldName}.type 只支持 bearer`);
  }
  if (typeof value.api_key !== "string") {
    throw new Error(`${fieldName}.api_key 必须是字符串`);
  }
  const apiKey = value.api_key.trim();
  if (
    apiKey.length === 0 ||
    Buffer.byteLength(apiKey, "utf8") > PROVIDER_POOL_MAX_CREDENTIAL_BYTES ||
    /[\u0000-\u001f\u007f]/.test(apiKey)
  ) {
    throw new Error(`${fieldName}.api_key 格式无效`);
  }
  return { type: "bearer", api_key: apiKey };
}

function normalizeProviderModelRouting(value, fieldName) {
  const source = value === undefined ? {} : value;
  assertProviderPoolKeys(source, ["unmapped_policy", "routes"], fieldName);
  const unmappedPolicy = source.unmapped_policy === undefined
    ? "passthrough"
    : source.unmapped_policy;
  if (unmappedPolicy !== "passthrough" && unmappedPolicy !== "strict") {
    throw new Error(`${fieldName}.unmapped_policy 必须是 passthrough 或 strict`);
  }
  const routeSources = normalizeProviderPoolArray(
    source.routes,
    [],
    `${fieldName}.routes`,
    PROVIDER_POOL_MAX_ROUTES,
  );
  const routeIds = new Set();
  const requestedModels = new Set();
  const routes = routeSources.map((route, index) => {
    const routeField = `${fieldName}.routes[${index}]`;
    assertProviderPoolKeys(
      route,
      ["id", "requested_model", "routed_model"],
      routeField,
    );
    const id = normalizeProviderPoolId(route.id, `${routeField}.id`);
    const requestedModel = normalizeProviderPoolText(
      route.requested_model,
      "",
      `${routeField}.requested_model`,
    );
    const routedModel = normalizeProviderPoolText(
      route.routed_model,
      "",
      `${routeField}.routed_model`,
    );
    if (routeIds.has(id)) {
      throw new Error(`${fieldName}.routes 的 id 必须唯一`);
    }
    if (requestedModels.has(requestedModel)) {
      throw new Error(`${fieldName}.routes 的 requested_model 必须唯一`);
    }
    routeIds.add(id);
    requestedModels.add(requestedModel);
    return {
      id,
      requested_model: requestedModel,
      routed_model: routedModel,
    };
  });
  return { unmapped_policy: unmappedPolicy, routes };
}

/** 规范化全局模型到供应商集合的精确路由规则。 */
function normalizeProviderSelectionRules(value, providerIds, fieldName) {
  const ruleSources = normalizeProviderPoolArray(
    value,
    [],
    fieldName,
    PROVIDER_POOL_MAX_ROUTES,
  );
  const ruleIds = new Set();
  const requestedModels = new Set();
  return ruleSources.map((rule, index) => {
    const ruleField = `${fieldName}[${index}]`;
    assertProviderPoolKeys(
      rule,
      ["id", "requested_model", "mode", "provider_ids"],
      ruleField,
    );
    const id = normalizeProviderPoolId(rule.id, `${ruleField}.id`);
    const requestedModel = normalizeProviderPoolText(
      rule.requested_model,
      "",
      `${ruleField}.requested_model`,
    );
    if (rule.mode !== "exclusive" && rule.mode !== "fallback") {
      throw new Error(`${ruleField}.mode 必须是 exclusive 或 fallback`);
    }
    const providerIdSources = normalizeProviderPoolArray(
      rule.provider_ids,
      [],
      `${ruleField}.provider_ids`,
      PROVIDER_POOL_MAX_PROVIDERS,
    );
    if (providerIdSources.length === 0) {
      throw new Error(`${ruleField}.provider_ids 不得为空`);
    }
    const seenProviderIds = new Set();
    const normalizedProviderIds = providerIdSources.map((providerId, providerIndex) => {
      const normalizedProviderId = normalizeProviderPoolId(
        providerId,
        `${ruleField}.provider_ids[${providerIndex}]`,
      );
      if (seenProviderIds.has(normalizedProviderId)) {
        throw new Error(`${ruleField}.provider_ids 不得重复`);
      }
      if (!providerIds.has(normalizedProviderId)) {
        throw new Error(`${ruleField}.provider_ids 引用了不存在的 Provider`);
      }
      seenProviderIds.add(normalizedProviderId);
      return normalizedProviderId;
    });
    if (ruleIds.has(id)) {
      throw new Error(`${fieldName} 的 id 必须唯一`);
    }
    if (requestedModels.has(requestedModel)) {
      throw new Error(`${fieldName} 的 requested_model 必须唯一`);
    }
    ruleIds.add(id);
    requestedModels.add(requestedModel);
    return {
      id,
      requested_model: requestedModel,
      mode: rule.mode,
      provider_ids: normalizedProviderIds,
    };
  });
}

function normalizeProviderPoolAccount(
  value,
  fieldName,
  { allowStoredCredential = false, allowPublicCredentialMetadata = false } = {},
) {
  const allowedKeys = [
    "id",
    "name",
    "enabled",
    "max_concurrency",
    "state_scope_id",
  ];
  if (allowStoredCredential) allowedKeys.push("credential");
  if (allowPublicCredentialMetadata) {
    allowedKeys.push("credential_configured", "credential_preview");
  }
  assertProviderPoolKeys(value, allowedKeys, fieldName);
  const id = normalizeProviderPoolId(value.id, `${fieldName}.id`);
  const name = normalizeProviderPoolText(value.name, id, `${fieldName}.name`, {
    maximumLength: 128,
  });
  const enabled = normalizeProviderPoolBoolean(value.enabled, true, `${fieldName}.enabled`);
  const maxConcurrency = normalizeProviderPoolInteger(
    value.max_concurrency,
    1,
    1,
    256,
    `${fieldName}.max_concurrency`,
  );
  const stateScopeId = normalizeProviderPoolText(
    value.state_scope_id,
    id,
    `${fieldName}.state_scope_id`,
    { maximumLength: 128 },
  );
  if (
    allowPublicCredentialMetadata &&
    value.credential_configured !== undefined &&
    typeof value.credential_configured !== "boolean"
  ) {
    throw new Error(`${fieldName}.credential_configured 必须是 boolean`);
  }
  if (
    allowPublicCredentialMetadata &&
    value.credential_preview !== undefined &&
    value.credential_preview !== null &&
    typeof value.credential_preview !== "string"
  ) {
    throw new Error(`${fieldName}.credential_preview 必须是字符串或 null`);
  }
  const account = {
    id,
    name,
    enabled,
    max_concurrency: maxConcurrency,
    state_scope_id: stateScopeId,
  };
  if (allowStoredCredential) {
    const credential = normalizeProviderCredential(value.credential, `${fieldName}.credential`);
    if (credential) account.credential = credential;
  }
  return account;
}

function normalizeProviderPoolProvider(
  value,
  fieldName,
  { allowStoredCredential = false, allowPublicCredentialMetadata = false } = {},
) {
  assertProviderPoolKeys(
    value,
    [
      "id",
      "name",
      "enabled",
      "base_url",
      "priority",
      "weight",
      "max_concurrency",
      "state_namespace",
      "cooldown_mode",
      "circuit_breaker_mode",
      "responses_state_not_found_codes",
      "model_routing",
      "accounts",
    ],
    fieldName,
  );
  const id = normalizeProviderPoolId(value.id, `${fieldName}.id`);
  const name = normalizeProviderPoolText(value.name, id, `${fieldName}.name`, {
    maximumLength: 128,
  });
  const enabled = normalizeProviderPoolBoolean(value.enabled, true, `${fieldName}.enabled`);
  const baseUrl = normalizeProviderBaseUrl(value.base_url, `${fieldName}.base_url`);
  const priority = normalizeProviderPoolInteger(
    value.priority,
    100,
    0,
    100_000,
    `${fieldName}.priority`,
  );
  const weight = normalizeProviderPoolInteger(
    value.weight,
    1,
    1,
    10_000,
    `${fieldName}.weight`,
  );
  const maxConcurrency = normalizeProviderPoolInteger(
    value.max_concurrency,
    1,
    1,
    256,
    `${fieldName}.max_concurrency`,
  );
  const stateNamespace = normalizeProviderPoolText(
    value.state_namespace,
    id,
    `${fieldName}.state_namespace`,
    { maximumLength: 128 },
  );
  const cooldownMode = value.cooldown_mode === undefined ? "inherit" : value.cooldown_mode;
  if (cooldownMode !== "inherit" && cooldownMode !== "disabled") {
    throw new Error(`${fieldName}.cooldown_mode 必须是 inherit 或 disabled`);
  }
  const circuitBreakerMode = value.circuit_breaker_mode === undefined
    ? "inherit"
    : value.circuit_breaker_mode;
  if (circuitBreakerMode !== "inherit" && circuitBreakerMode !== "disabled") {
    throw new Error(`${fieldName}.circuit_breaker_mode 必须是 inherit 或 disabled`);
  }
  const stateNotFoundCodes = normalizeProviderPoolArray(
    value.responses_state_not_found_codes,
    [],
    `${fieldName}.responses_state_not_found_codes`,
    64,
  ).map((code, index) =>
    normalizeProviderPoolText(
      code,
      "",
      `${fieldName}.responses_state_not_found_codes[${index}]`,
      { maximumLength: 128, pattern: PROVIDER_POOL_ERROR_CODE_PATTERN },
    ),
  );
  if (new Set(stateNotFoundCodes).size !== stateNotFoundCodes.length) {
    throw new Error(`${fieldName}.responses_state_not_found_codes 不得重复`);
  }
  const accountSources = normalizeProviderPoolArray(
    value.accounts,
    [],
    `${fieldName}.accounts`,
    PROVIDER_POOL_MAX_ACCOUNTS,
  );
  const accountIds = new Set();
  const accounts = accountSources.map((account, index) => {
    const normalized = normalizeProviderPoolAccount(
      account,
      `${fieldName}.accounts[${index}]`,
      { allowStoredCredential, allowPublicCredentialMetadata },
    );
    if (accountIds.has(normalized.id)) {
      throw new Error(`${fieldName}.accounts 的 id 必须唯一`);
    }
    accountIds.add(normalized.id);
    return normalized;
  });
  return {
    id,
    name,
    enabled,
    base_url: baseUrl,
    priority,
    weight,
    max_concurrency: maxConcurrency,
    state_namespace: stateNamespace,
    cooldown_mode: cooldownMode,
    circuit_breaker_mode: circuitBreakerMode,
    responses_state_not_found_codes: stateNotFoundCodes,
    model_routing: normalizeProviderModelRouting(
      value.model_routing,
      `${fieldName}.model_routing`,
    ),
    accounts,
  };
}

function validateProviderPoolEnabledCandidate(providerPool) {
  if (!providerPool.enabled) return providerPool;
  const hasDispatchableAccount = providerPool.providers.some(
    (provider) => provider.enabled && provider.accounts.some(
      (account) => account.enabled && typeof account.credential?.api_key === "string",
    ),
  );
  if (!hasDispatchableAccount) {
    throw new Error("provider_pool 开启时至少需要一个启用的供应商和已配置凭据的账号");
  }
  return providerPool;
}

function normalizeProviderPoolConfig(
  value,
  { allowStoredCredential = false, allowPublicCredentialMetadata = false } = {},
) {
  const defaults = createDefaultProviderPoolConfig();
  const source = value === undefined ? {} : value;
  assertProviderPoolKeys(
    source,
    [
      "enabled",
      "max_queued_requests",
      "upstream_fetch_concurrency",
      "selection",
      "model_routing",
      "cooldown",
      "circuit_breaker",
      "stateful_affinity",
      "providers",
    ],
    "provider_pool",
  );

  const fetchConcurrency = source.upstream_fetch_concurrency === undefined
    ? {}
    : source.upstream_fetch_concurrency;
  assertProviderPoolKeys(
    fetchConcurrency,
    ["enabled", "limit"],
    "provider_pool.upstream_fetch_concurrency",
  );
  const selection = source.selection === undefined ? {} : source.selection;
  assertProviderPoolKeys(
    selection,
    ["mode", "max_provider_switches_per_round", "max_provider_switches_per_request"],
    "provider_pool.selection",
  );
  const selectionMode = selection.mode === undefined
    ? defaults.selection.mode
    : selection.mode;
  if (selectionMode !== "priority_overflow" && selectionMode !== "weighted_share") {
    throw new Error("provider_pool.selection.mode 必须是 priority_overflow 或 weighted_share");
  }
  const switchesPerRound = normalizeProviderPoolInteger(
    selection.max_provider_switches_per_round,
    defaults.selection.max_provider_switches_per_round,
    0,
    32,
    "provider_pool.selection.max_provider_switches_per_round",
  );
  const switchesPerRequest = normalizeProviderPoolInteger(
    selection.max_provider_switches_per_request,
    defaults.selection.max_provider_switches_per_request,
    0,
    256,
    "provider_pool.selection.max_provider_switches_per_request",
  );
  if (switchesPerRound > switchesPerRequest) {
    throw new Error("provider_pool 的每轮切换上限不得大于每请求上限");
  }

  const modelRouting = source.model_routing === undefined ? {} : source.model_routing;
  assertProviderPoolKeys(
    modelRouting,
    ["enabled", "provider_rules"],
    "provider_pool.model_routing",
  );
  const cooldown = source.cooldown === undefined ? {} : source.cooldown;
  assertProviderPoolKeys(
    cooldown,
    [
      "enabled",
      "default_429_ms",
      "all_accounts_429_window_ms",
      "capacity_ms",
      "model_error_ms",
      "retry_after_min_ms",
      "retry_after_max_ms",
    ],
    "provider_pool.cooldown",
  );
  const normalizedCooldown = {
    enabled: normalizeProviderPoolBoolean(
      cooldown.enabled,
      defaults.cooldown.enabled,
      "provider_pool.cooldown.enabled",
    ),
    default_429_ms: normalizeProviderPoolInteger(
      cooldown.default_429_ms,
      defaults.cooldown.default_429_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.default_429_ms",
    ),
    all_accounts_429_window_ms: normalizeProviderPoolInteger(
      cooldown.all_accounts_429_window_ms,
      defaults.cooldown.all_accounts_429_window_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.all_accounts_429_window_ms",
    ),
    capacity_ms: normalizeProviderPoolInteger(
      cooldown.capacity_ms,
      defaults.cooldown.capacity_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.capacity_ms",
    ),
    model_error_ms: normalizeProviderPoolInteger(
      cooldown.model_error_ms,
      defaults.cooldown.model_error_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.model_error_ms",
    ),
    retry_after_min_ms: normalizeProviderPoolInteger(
      cooldown.retry_after_min_ms,
      defaults.cooldown.retry_after_min_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.retry_after_min_ms",
    ),
    retry_after_max_ms: normalizeProviderPoolInteger(
      cooldown.retry_after_max_ms,
      defaults.cooldown.retry_after_max_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.cooldown.retry_after_max_ms",
    ),
  };
  if (normalizedCooldown.retry_after_min_ms > normalizedCooldown.retry_after_max_ms) {
    throw new Error("provider_pool.cooldown.retry_after_min_ms 不得大于 retry_after_max_ms");
  }

  const breaker = source.circuit_breaker === undefined ? {} : source.circuit_breaker;
  assertProviderPoolKeys(
    breaker,
    [
      "enabled",
      "transport_failure_threshold",
      "transport_window_ms",
      "http_5xx_failure_threshold",
      "http_5xx_window_ms",
      "open_base_ms",
      "open_max_ms",
      "half_open_max_probes",
      "recovery_successes_per_step",
      "recovery_weight_steps_bps",
    ],
    "provider_pool.circuit_breaker",
  );
  const recoverySteps = normalizeProviderPoolArray(
    breaker.recovery_weight_steps_bps,
    defaults.circuit_breaker.recovery_weight_steps_bps,
    "provider_pool.circuit_breaker.recovery_weight_steps_bps",
    8,
  ).map((step, index) =>
    normalizeProviderPoolInteger(
      step,
      undefined,
      1,
      10_000,
      `provider_pool.circuit_breaker.recovery_weight_steps_bps[${index}]`,
    ),
  );
  if (
    recoverySteps.length === 0 ||
    recoverySteps[recoverySteps.length - 1] !== 10_000 ||
    recoverySteps.some((step, index) => index > 0 && step <= recoverySteps[index - 1])
  ) {
    throw new Error("provider_pool.circuit_breaker.recovery_weight_steps_bps 必须严格递增并以 10000 结束");
  }
  const normalizedBreaker = {
    enabled: normalizeProviderPoolBoolean(
      breaker.enabled,
      defaults.circuit_breaker.enabled,
      "provider_pool.circuit_breaker.enabled",
    ),
    transport_failure_threshold: normalizeProviderPoolInteger(
      breaker.transport_failure_threshold,
      defaults.circuit_breaker.transport_failure_threshold,
      1,
      1000,
      "provider_pool.circuit_breaker.transport_failure_threshold",
    ),
    transport_window_ms: normalizeProviderPoolInteger(
      breaker.transport_window_ms,
      defaults.circuit_breaker.transport_window_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.circuit_breaker.transport_window_ms",
    ),
    http_5xx_failure_threshold: normalizeProviderPoolInteger(
      breaker.http_5xx_failure_threshold,
      defaults.circuit_breaker.http_5xx_failure_threshold,
      1,
      1000,
      "provider_pool.circuit_breaker.http_5xx_failure_threshold",
    ),
    http_5xx_window_ms: normalizeProviderPoolInteger(
      breaker.http_5xx_window_ms,
      defaults.circuit_breaker.http_5xx_window_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.circuit_breaker.http_5xx_window_ms",
    ),
    open_base_ms: normalizeProviderPoolInteger(
      breaker.open_base_ms,
      defaults.circuit_breaker.open_base_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.circuit_breaker.open_base_ms",
    ),
    open_max_ms: normalizeProviderPoolInteger(
      breaker.open_max_ms,
      defaults.circuit_breaker.open_max_ms,
      1,
      PROVIDER_POOL_MAX_TIMER_MS,
      "provider_pool.circuit_breaker.open_max_ms",
    ),
    half_open_max_probes: normalizeProviderPoolInteger(
      breaker.half_open_max_probes,
      defaults.circuit_breaker.half_open_max_probes,
      1,
      1,
      "provider_pool.circuit_breaker.half_open_max_probes",
    ),
    recovery_successes_per_step: normalizeProviderPoolInteger(
      breaker.recovery_successes_per_step,
      defaults.circuit_breaker.recovery_successes_per_step,
      1,
      1000,
      "provider_pool.circuit_breaker.recovery_successes_per_step",
    ),
    recovery_weight_steps_bps: recoverySteps,
  };
  if (normalizedBreaker.open_base_ms > normalizedBreaker.open_max_ms) {
    throw new Error("provider_pool.circuit_breaker.open_base_ms 不得大于 open_max_ms");
  }

  const affinity = source.stateful_affinity === undefined ? {} : source.stateful_affinity;
  assertProviderPoolKeys(
    affinity,
    [
      "enabled",
      "max_entries",
      "idle_ttl_ms",
      "cleanup_interval_ms",
      "miss_policy",
      "preserve_previous_response_id",
    ],
    "provider_pool.stateful_affinity",
  );
  const missPolicy = affinity.miss_policy === undefined
    ? defaults.stateful_affinity.miss_policy
    : affinity.miss_policy;
  if (missPolicy !== "discover_and_bind") {
    throw new Error("provider_pool.stateful_affinity.miss_policy 只支持 discover_and_bind");
  }
  const preservePreviousResponseId = normalizeProviderPoolBoolean(
    affinity.preserve_previous_response_id,
    defaults.stateful_affinity.preserve_previous_response_id,
    "provider_pool.stateful_affinity.preserve_previous_response_id",
  );
  if (!preservePreviousResponseId) {
    throw new Error("provider_pool.stateful_affinity.preserve_previous_response_id 必须为 true");
  }

  const providerSources = normalizeProviderPoolArray(
    source.providers,
    [],
    "provider_pool.providers",
    PROVIDER_POOL_MAX_PROVIDERS,
  );
  const providerIds = new Set();
  const providers = providerSources.map((provider, index) => {
    const normalized = normalizeProviderPoolProvider(
      provider,
      `provider_pool.providers[${index}]`,
      { allowStoredCredential, allowPublicCredentialMetadata },
    );
    if (providerIds.has(normalized.id)) {
      throw new Error("provider_pool.providers 的 id 必须唯一");
    }
    providerIds.add(normalized.id);
    return normalized;
  });
  const providerRules = normalizeProviderSelectionRules(
    modelRouting.provider_rules,
    providerIds,
    "provider_pool.model_routing.provider_rules",
  );

  const normalized = {
    enabled: normalizeProviderPoolBoolean(
      source.enabled,
      defaults.enabled,
      "provider_pool.enabled",
    ),
    max_queued_requests: normalizeProviderPoolInteger(
      source.max_queued_requests,
      defaults.max_queued_requests,
      1,
      PROVIDER_POOL_MAX_QUEUED_REQUESTS,
      "provider_pool.max_queued_requests",
    ),
    upstream_fetch_concurrency: {
      enabled: normalizeProviderPoolBoolean(
        fetchConcurrency.enabled,
        defaults.upstream_fetch_concurrency.enabled,
        "provider_pool.upstream_fetch_concurrency.enabled",
      ),
      limit: normalizeProviderPoolInteger(
        fetchConcurrency.limit,
        defaults.upstream_fetch_concurrency.limit,
        1,
        256,
        "provider_pool.upstream_fetch_concurrency.limit",
      ),
    },
    selection: {
      mode: selectionMode,
      max_provider_switches_per_round: switchesPerRound,
      max_provider_switches_per_request: switchesPerRequest,
    },
    model_routing: {
      enabled: normalizeProviderPoolBoolean(
        modelRouting.enabled,
        defaults.model_routing.enabled,
        "provider_pool.model_routing.enabled",
      ),
      provider_rules: providerRules,
    },
    cooldown: normalizedCooldown,
    circuit_breaker: normalizedBreaker,
    stateful_affinity: {
      enabled: normalizeProviderPoolBoolean(
        affinity.enabled,
        defaults.stateful_affinity.enabled,
        "provider_pool.stateful_affinity.enabled",
      ),
      max_entries: normalizeProviderPoolInteger(
        affinity.max_entries,
        defaults.stateful_affinity.max_entries,
        1,
        1_000_000,
        "provider_pool.stateful_affinity.max_entries",
      ),
      idle_ttl_ms: normalizeProviderPoolInteger(
        affinity.idle_ttl_ms,
        defaults.stateful_affinity.idle_ttl_ms,
        1000,
        PROVIDER_POOL_MAX_TIMER_MS,
        "provider_pool.stateful_affinity.idle_ttl_ms",
      ),
      cleanup_interval_ms: normalizeProviderPoolInteger(
        affinity.cleanup_interval_ms,
        defaults.stateful_affinity.cleanup_interval_ms,
        1000,
        PROVIDER_POOL_MAX_TIMER_MS,
        "provider_pool.stateful_affinity.cleanup_interval_ms",
      ),
      miss_policy: missPolicy,
      preserve_previous_response_id: preservePreviousResponseId,
    },
    providers,
  };
  return allowStoredCredential ? validateProviderPoolEnabledCandidate(normalized) : normalized;
}

function buildProviderPoolCredentialIndex(providerPool) {
  const index = new Map();
  for (const provider of providerPool?.providers || []) {
    for (const account of provider.accounts || []) {
      index.set(`${provider.id}\u0000${account.id}`, account.credential || null);
    }
  }
  return index;
}

function normalizeCredentialOperation(value, index) {
  const fieldName = `credential_ops[${index}]`;
  assertProviderPoolKeys(value, ["provider_id", "account_id", "op", "value"], fieldName);
  const providerId = normalizeProviderPoolId(value.provider_id, `${fieldName}.provider_id`);
  const accountId = normalizeProviderPoolId(value.account_id, `${fieldName}.account_id`);
  if (!new Set(["keep", "replace", "clear"]).has(value.op)) {
    throw new Error(`${fieldName}.op 必须是 keep、replace 或 clear`);
  }
  const hasValue = Object.hasOwn(value, "value");
  if (value.op === "replace") {
    if (!hasValue || typeof value.value !== "string") {
      throw new Error(`${fieldName}.replace 必须携带字符串 value`);
    }
    const credential = normalizeProviderCredential(
      { type: "bearer", api_key: value.value },
      fieldName,
    );
    return { providerId, accountId, op: value.op, credential };
  }
  if (hasValue) {
    throw new Error(`${fieldName}.${value.op} 不得携带 value`);
  }
  return { providerId, accountId, op: value.op, credential: null };
}

function buildManagedProviderPoolConfig(currentProviderPool, publicSnapshot, credentialOps) {
  if (!Array.isArray(credentialOps)) {
    throw new Error("provider_pool 更新必须携带 credential_ops 数组");
  }
  const candidate = normalizeProviderPoolConfig(publicSnapshot, {
    allowPublicCredentialMetadata: true,
  });
  const previousCredentials = buildProviderPoolCredentialIndex(currentProviderPool);
  const operations = new Map();
  for (const [index, rawOperation] of credentialOps.entries()) {
    const operation = normalizeCredentialOperation(rawOperation, index);
    const key = `${operation.providerId}\u0000${operation.accountId}`;
    if (operations.has(key)) {
      throw new Error("同一 provider/account 的 credential op 不得重复");
    }
    operations.set(key, operation);
  }

  let accountCount = 0;
  for (const provider of candidate.providers) {
    for (const account of provider.accounts) {
      accountCount += 1;
      const key = `${provider.id}\u0000${account.id}`;
      const operation = operations.get(key);
      if (!operation) {
        throw new Error(`credential_ops 缺少 ${provider.id}/${account.id}`);
      }
      const credential = operation.op === "keep"
        ? previousCredentials.get(key)
        : operation.op === "replace"
          ? operation.credential
          : null;
      if (credential) {
        account.credential = { ...credential };
      }
    }
  }
  if (operations.size !== accountCount) {
    throw new Error("credential_ops 包含 provider_pool 中不存在的账号");
  }
  return validateProviderPoolEnabledCandidate(candidate);
}

function buildCredentialPreview(apiKey) {
  const suffix = `${apiKey || ""}`.slice(-4).padStart(4, "*");
  return `****${suffix}`;
}

function toPublicConfig(config) {
  const publicConfig = JSON.parse(JSON.stringify(config || {}));
  const rawProviders = config?.provider_pool?.providers || [];
  const publicProviders = publicConfig?.provider_pool?.providers || [];
  for (let providerIndex = 0; providerIndex < publicProviders.length; providerIndex += 1) {
    const rawAccounts = rawProviders[providerIndex]?.accounts || [];
    const publicAccounts = publicProviders[providerIndex]?.accounts || [];
    for (let accountIndex = 0; accountIndex < publicAccounts.length; accountIndex += 1) {
      const rawCredential = rawAccounts[accountIndex]?.credential;
      delete publicAccounts[accountIndex].credential;
      publicAccounts[accountIndex].credential_configured = Boolean(rawCredential?.api_key);
      publicAccounts[accountIndex].credential_preview = rawCredential?.api_key
        ? buildCredentialPreview(rawCredential.api_key)
        : null;
    }
  }
  return publicConfig;
}

function normalizeConfigSchemaVersion(value) {
  if (value === undefined) return CONFIG_SCHEMA_VERSION;
  if (value !== CONFIG_SCHEMA_VERSION) {
    throw new Error(`config_schema_version 只支持 ${CONFIG_SCHEMA_VERSION}`);
  }
  return value;
}

function normalizeConfigRevision(value) {
  if (value === undefined) return INITIAL_CONFIG_REVISION;
  if (!Number.isSafeInteger(value) || value < INITIAL_CONFIG_REVISION) {
    throw new Error("config_revision 必须是正整数");
  }
  return value;
}

function assertProviderPoolDeploymentBoundary(config) {
  if (config.provider_pool?.enabled && !isLoopbackHostname(config.listen_host)) {
    throw new Error("provider_pool 开启时当前版本只允许 loopback listen_host");
  }
}

function normalizeGuardRetryAttempts(value) {
  const text = `${value ?? ""}`.trim();
  if (text === "") {
    throw new Error("guard_retry_attempts 必须是大于等于 0 的整数");
  }
  const parsed = Number.parseInt(text, 10);
  if (!Number.isInteger(parsed) || String(parsed) !== text || parsed < 0) {
    throw new Error("guard_retry_attempts 必须是大于等于 0 的整数");
  }
  return parsed;
}

function normalizeBoundedObservabilityInteger(value, fallback, minimum, maximum) {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    return fallback;
  }
  return parsed;
}

function normalizeObservabilityConfig(input = {}) {
  const defaults = DEFAULT_CONFIG.observability;
  const source = input && typeof input === "object" && !Array.isArray(input) ? input : {};
  const analytics = source.analytics && typeof source.analytics === "object" ? source.analytics : {};
  const interceptErrors =
    source.intercept_errors && typeof source.intercept_errors === "object"
      ? source.intercept_errors
      : {};
  const logs = source.logs && typeof source.logs === "object" ? source.logs : {};
  const persistenceMode = source.persistence_mode === "audit" ? "audit" : "lightweight";
  const maxLogFileBytes = normalizeBoundedObservabilityInteger(
    logs.max_file_bytes,
    defaults.logs.max_file_bytes,
    64 * 1024,
    512 * 1024 * 1024,
  );
  const logRetentionMaxBytes = normalizeBoundedObservabilityInteger(
    logs.retention_max_bytes,
    defaults.logs.retention_max_bytes,
    128 * 1024,
    2 * 1024 * 1024 * 1024,
  );
  const logQueueMaxBytes = normalizeBoundedObservabilityInteger(
    logs.queue_max_bytes,
    defaults.logs.queue_max_bytes,
    64 * 1024,
    LOG_WRITE_QUEUE_CONFIG_MAX_BYTES,
  );
  const logFlushByteThreshold = normalizeBoundedObservabilityInteger(
    logs.flush_byte_threshold,
    defaults.logs.flush_byte_threshold,
    1024,
    LOG_FLUSH_BYTE_THRESHOLD_MAX_BYTES,
  );
  const logFlushMaxDelayMs = normalizeBoundedObservabilityInteger(
    logs.flush_max_delay_ms,
    LOG_FLUSH_MAX_DELAY_MS,
    50,
    10 * 1000,
  );
  return {
    persistence_mode: persistenceMode,
    analytics: {
      flush_sample_threshold: normalizeBoundedObservabilityInteger(
        analytics.flush_sample_threshold,
        defaults.analytics.flush_sample_threshold,
        1,
        10000,
      ),
      flush_byte_threshold: normalizeBoundedObservabilityInteger(
        analytics.flush_byte_threshold,
        defaults.analytics.flush_byte_threshold,
        64 * 1024,
        128 * 1024 * 1024,
      ),
      flush_max_delay_ms: normalizeBoundedObservabilityInteger(
        analytics.flush_max_delay_ms,
        defaults.analytics.flush_max_delay_ms,
        100,
        60 * 1000,
      ),
      memory_limit_bytes: normalizeBoundedObservabilityInteger(
        analytics.memory_limit_bytes,
        defaults.analytics.memory_limit_bytes,
        1024 * 1024,
        256 * 1024 * 1024,
      ),
    },
    intercept_errors: {
      flush_record_threshold: normalizeBoundedObservabilityInteger(
        interceptErrors.flush_record_threshold,
        defaults.intercept_errors.flush_record_threshold,
        1,
        1000,
      ),
      flush_byte_threshold: normalizeBoundedObservabilityInteger(
        interceptErrors.flush_byte_threshold,
        defaults.intercept_errors.flush_byte_threshold,
        16 * 1024,
        32 * 1024 * 1024,
      ),
      flush_max_delay_ms: normalizeBoundedObservabilityInteger(
        interceptErrors.flush_max_delay_ms,
        defaults.intercept_errors.flush_max_delay_ms,
        100,
        60 * 1000,
      ),
      memory_limit_bytes: normalizeBoundedObservabilityInteger(
        interceptErrors.memory_limit_bytes,
        defaults.intercept_errors.memory_limit_bytes,
        256 * 1024,
        64 * 1024 * 1024,
      ),
    },
    logs: {
      // 活跃日志也属于总保留容量，不能单独突破 retention 上限。
      max_file_bytes: Math.min(maxLogFileBytes, logRetentionMaxBytes),
      retention_max_bytes: logRetentionMaxBytes,
      queue_max_bytes: logQueueMaxBytes,
      // 单批写入不能比队列或单日志文件还大，否则批次无法进入队列或会写穿空文件。
      flush_byte_threshold: Math.min(
        logFlushByteThreshold,
        logQueueMaxBytes,
        maxLogFileBytes,
        logRetentionMaxBytes,
      ),
      flush_max_delay_ms: logFlushMaxDelayMs,
    },
  };
}

function assertEditableObservabilityObject(value, fieldName) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`${fieldName} 必须是对象`);
  }
}

function assertEditableObservabilityFields(value, fieldName, allowedFields) {
  for (const key of Object.keys(value)) {
    if (!allowedFields.has(key)) {
      throw new Error(`${fieldName}.${key} 不是可编辑配置项`);
    }
  }
}

function normalizeEditableObservabilityInteger(value, fieldName, minimum, maximum) {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${fieldName} 必须是 ${minimum}-${maximum} 的整数`);
  }
  return value;
}

/**
 * 管理页保存时必须显式拒绝无效观测阈值，不能沿用启动加载时的静默回退策略。
 * 启动加载仍使用 normalizeObservabilityConfig，以兼容已有的手工配置文件。
 */
function normalizeEditableObservabilityConfig(currentObservability, patch) {
  assertEditableObservabilityObject(patch, "observability");
  const current = normalizeObservabilityConfig(currentObservability);
  const next = {
    persistence_mode: current.persistence_mode,
    analytics: { ...current.analytics },
    intercept_errors: { ...current.intercept_errors },
    logs: { ...current.logs },
  };
  const groups = [
    [
      "analytics",
      new Set([
        "flush_sample_threshold",
        "flush_byte_threshold",
        "flush_max_delay_ms",
        "memory_limit_bytes",
      ]),
    ],
    [
      "intercept_errors",
      new Set([
        "flush_record_threshold",
        "flush_byte_threshold",
        "flush_max_delay_ms",
        "memory_limit_bytes",
      ]),
    ],
    [
      "logs",
      new Set([
        "max_file_bytes",
        "retention_max_bytes",
        "queue_max_bytes",
        "flush_byte_threshold",
        "flush_max_delay_ms",
      ]),
    ],
  ];
  const allowedTopLevelFields = new Set(["persistence_mode", ...groups.map(([name]) => name)]);
  assertEditableObservabilityFields(patch, "observability", allowedTopLevelFields);

  if (patch.persistence_mode !== undefined) {
    if (patch.persistence_mode !== "lightweight" && patch.persistence_mode !== "audit") {
      throw new Error("observability.persistence_mode 必须是 lightweight 或 audit");
    }
    next.persistence_mode = patch.persistence_mode;
  }

  for (const [groupName, allowedFields] of groups) {
    const groupPatch = patch[groupName];
    if (groupPatch === undefined) {
      continue;
    }
    assertEditableObservabilityObject(groupPatch, `observability.${groupName}`);
    assertEditableObservabilityFields(groupPatch, `observability.${groupName}`, allowedFields);
    Object.assign(next[groupName], groupPatch);
  }

  next.analytics.flush_sample_threshold = normalizeEditableObservabilityInteger(
    next.analytics.flush_sample_threshold,
    "observability.analytics.flush_sample_threshold",
    1,
    10000,
  );
  next.analytics.flush_byte_threshold = normalizeEditableObservabilityInteger(
    next.analytics.flush_byte_threshold,
    "observability.analytics.flush_byte_threshold",
    64 * 1024,
    128 * 1024 * 1024,
  );
  next.analytics.flush_max_delay_ms = normalizeEditableObservabilityInteger(
    next.analytics.flush_max_delay_ms,
    "observability.analytics.flush_max_delay_ms",
    100,
    60 * 1000,
  );
  next.analytics.memory_limit_bytes = normalizeEditableObservabilityInteger(
    next.analytics.memory_limit_bytes,
    "observability.analytics.memory_limit_bytes",
    1024 * 1024,
    256 * 1024 * 1024,
  );
  next.intercept_errors.flush_record_threshold = normalizeEditableObservabilityInteger(
    next.intercept_errors.flush_record_threshold,
    "observability.intercept_errors.flush_record_threshold",
    1,
    1000,
  );
  next.intercept_errors.flush_byte_threshold = normalizeEditableObservabilityInteger(
    next.intercept_errors.flush_byte_threshold,
    "observability.intercept_errors.flush_byte_threshold",
    16 * 1024,
    32 * 1024 * 1024,
  );
  next.intercept_errors.flush_max_delay_ms = normalizeEditableObservabilityInteger(
    next.intercept_errors.flush_max_delay_ms,
    "observability.intercept_errors.flush_max_delay_ms",
    100,
    60 * 1000,
  );
  next.intercept_errors.memory_limit_bytes = normalizeEditableObservabilityInteger(
    next.intercept_errors.memory_limit_bytes,
    "observability.intercept_errors.memory_limit_bytes",
    256 * 1024,
    64 * 1024 * 1024,
  );
  next.logs.max_file_bytes = normalizeEditableObservabilityInteger(
    next.logs.max_file_bytes,
    "observability.logs.max_file_bytes",
    64 * 1024,
    512 * 1024 * 1024,
  );
  next.logs.retention_max_bytes = normalizeEditableObservabilityInteger(
    next.logs.retention_max_bytes,
    "observability.logs.retention_max_bytes",
    128 * 1024,
    2 * 1024 * 1024 * 1024,
  );
  next.logs.queue_max_bytes = normalizeEditableObservabilityInteger(
    next.logs.queue_max_bytes,
    "observability.logs.queue_max_bytes",
    64 * 1024,
    LOG_WRITE_QUEUE_CONFIG_MAX_BYTES,
  );
  next.logs.flush_byte_threshold = normalizeEditableObservabilityInteger(
    next.logs.flush_byte_threshold,
    "observability.logs.flush_byte_threshold",
    1024,
    LOG_FLUSH_BYTE_THRESHOLD_MAX_BYTES,
  );
  next.logs.flush_max_delay_ms = normalizeEditableObservabilityInteger(
    next.logs.flush_max_delay_ms,
    "observability.logs.flush_max_delay_ms",
    50,
    10 * 1000,
  );
  if (next.logs.max_file_bytes > next.logs.retention_max_bytes) {
    throw new Error("observability.logs.max_file_bytes 不能大于 retention_max_bytes");
  }
  const maxLogFlushBytes = Math.min(
    next.logs.max_file_bytes,
    next.logs.retention_max_bytes,
    next.logs.queue_max_bytes,
  );
  if (next.logs.flush_byte_threshold > maxLogFlushBytes) {
    throw new Error("observability.logs.flush_byte_threshold 不能大于日志文件、保留容量或队列容量");
  }
  return normalizeObservabilityConfig(next);
}

function normalizeUpstreamErrorAction(value, fallback) {
  if (value === undefined || value === null || `${value}`.trim() === "") {
    return fallback;
  }
  const normalized = `${value}`.trim().toLowerCase();
  if (!UPSTREAM_ERROR_ACTIONS.has(normalized)) {
    throw new Error(
      "上游错误动作必须是 pass_through、return_502、retry_then_pass_through 或 retry_then_502",
    );
  }
  return normalized;
}

function normalizeLatencyGuardInteger(value, fallback, fieldName) {
  if (value === undefined || value === null || `${value}`.trim() === "") {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > MAX_TIMER_DELAY_MS) {
    throw new Error(`${fieldName} 必须是 0-${MAX_TIMER_DELAY_MS} 的整数`);
  }
  return parsed;
}

function normalizeRetryPolicyCount(value, fallback, fieldName) {
  if (value === undefined || value === null || `${value}`.trim() === "") {
    return fallback;
  }
  const text = `${value}`.trim();
  const parsed = Number.parseInt(text, 10);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || String(parsed) !== text) {
    throw new Error(`${fieldName} 必须是大于等于 0 的整数`);
  }
  return parsed;
}

function normalizeRetryPolicyConfig(input, fallback, fieldName) {
  if (input !== undefined && input !== null && (typeof input !== "object" || Array.isArray(input))) {
    throw new Error(`${fieldName} 必须是对象`);
  }
  const source = input || {};
  const defaults = fallback || {
    enabled: true,
    max_retries: RETRY_POLICY_DEFAULT_MAX_RETRIES,
    interval_ms: RETRY_POLICY_DEFAULT_INTERVAL_MS,
  };
  const enabled = source.enabled === undefined ? Boolean(defaults.enabled) : source.enabled;
  if (typeof enabled !== "boolean") {
    throw new Error(`${fieldName}.enabled 必须是布尔值`);
  }
  return {
    enabled,
    max_retries: normalizeRetryPolicyCount(
      source.max_retries,
      defaults.max_retries,
      `${fieldName}.max_retries`,
    ),
    interval_ms: normalizeLatencyGuardInteger(
      source.interval_ms,
      defaults.interval_ms,
      `${fieldName}.interval_ms`,
    ),
  };
}

function normalizeRetryPolicyPatch(input, current, fallback, fieldName) {
  if (input === undefined) {
    return normalizeRetryPolicyConfig(current, fallback, fieldName);
  }
  if (input === null || typeof input !== "object" || Array.isArray(input)) {
    throw new Error(`${fieldName} 必须是对象`);
  }
  return normalizeRetryPolicyConfig(
    {
      ...(current || fallback),
      ...input,
    },
    fallback,
    fieldName,
  );
}

function buildLegacyRetryPolicy(action, maxRetries, fallback, fieldName) {
  const normalizedAction = normalizeUpstreamErrorAction(
    action,
    UPSTREAM_ERROR_ACTION_PASS_THROUGH,
  );
  return normalizeRetryPolicyConfig(
    {
      enabled: actionRequestsRetry(normalizedAction),
      max_retries: maxRetries,
      interval_ms: 0,
    },
    fallback,
    fieldName,
  );
}

function retryPolicyToLegacyAction(
  retryPolicy,
  exhaustionAction = UPSTREAM_ERROR_ACTION_PASS_THROUGH,
) {
  const retriesEnabled = retryPolicy?.enabled && Number(retryPolicy.max_retries || 0) > 0;
  const exhaustsTo502 = actionExhaustsTo502(
    normalizeUpstreamErrorAction(
      exhaustionAction,
      UPSTREAM_ERROR_ACTION_PASS_THROUGH,
    ),
  );
  if (retriesEnabled) {
    return exhaustsTo502
      ? UPSTREAM_ERROR_ACTION_RETRY_THEN_502
      : UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH;
  }
  return exhaustsTo502
    ? UPSTREAM_ERROR_ACTION_RETURN_502
    : UPSTREAM_ERROR_ACTION_PASS_THROUGH;
}

function normalizeLatencyGuardConfig(input, fallback = DEFAULT_CONFIG.latency_guard) {
  if (input !== undefined && input !== null && (typeof input !== "object" || Array.isArray(input))) {
    throw new Error("latency_guard 必须是对象");
  }
  const source = input || {};
  const normalized = {
    enabled: source.enabled === undefined ? Boolean(fallback.enabled) : Boolean(source.enabled),
    first_progress_timeout_ms: normalizeLatencyGuardInteger(
      source.first_progress_timeout_ms,
      fallback.first_progress_timeout_ms,
      "latency_guard.first_progress_timeout_ms",
    ),
    first_progress_action: normalizeUpstreamErrorAction(
      source.first_progress_action,
      fallback.first_progress_action,
    ),
    total_timeout_ms: normalizeLatencyGuardInteger(
      source.total_timeout_ms,
      fallback.total_timeout_ms,
      "latency_guard.total_timeout_ms",
    ),
  };
  if (!FIRST_PROGRESS_ACTIONS.has(normalized.first_progress_action)) {
    throw new Error("latency_guard.first_progress_action 必须是 return_502 或 retry_then_502");
  }
  if (
    normalized.enabled &&
    normalized.first_progress_timeout_ms === 0 &&
    normalized.total_timeout_ms === 0
  ) {
    throw new Error("启用 latency_guard 时至少一个超时阈值必须大于 0");
  }
  return normalized;
}

function normalizeContinuationMarkerText(value, fallback = CONTINUATION_MARKER_TEXT_DEFAULT) {
  if (typeof value !== "string") {
    return fallback;
  }
  return value.trim() ? value : fallback;
}

function normalizeStreamAction(value) {
  const normalized = `${value || ""}`.trim().toLowerCase();
  return STREAM_ACTIONS.has(normalized) ? normalized : DEFAULT_CONFIG.stream_action;
}

function normalizeTrackedFamilyList(values, fallback = []) {
  const normalized = normalizeStringList(values, fallback)
    .map((value) => normalizeModelFamily(value))
    .filter((value) => TRACKED_LOCAL_MODEL_FAMILIES.has(value));
  return [...new Set(normalized)];
}

function normalizeActiveProbeConfig(input = {}) {
  const defaults = DEFAULT_CONFIG.active_probe;
  const targetFamilies = normalizeTrackedFamilyList(input?.target_families, defaults.target_families);
  const requestedEnabled = Boolean(input?.enabled);
  return {
    enabled: requestedEnabled && targetFamilies.length > 0,
    interval_ms: normalizePositiveInteger(input?.interval_ms, defaults.interval_ms),
    startup_delay_ms: normalizePositiveInteger(input?.startup_delay_ms, defaults.startup_delay_ms),
    timeout_ms: normalizePositiveInteger(input?.timeout_ms, defaults.timeout_ms),
    target_families: targetFamilies,
    endpoint_candidates: normalizeStringList(
      input?.endpoint_candidates,
      defaults.endpoint_candidates,
    ).map(normalizePath),
    image_input: {
      enabled: input?.image_input?.enabled !== false,
    },
    response_structure: {
      enabled: Boolean(input?.response_structure?.enabled),
      repeat_count: normalizePositiveInteger(
        input?.response_structure?.repeat_count,
        defaults.response_structure.repeat_count,
      ),
    },
    identity_consistency: {
      enabled: Boolean(input?.identity_consistency?.enabled),
      repeat_count: normalizePositiveInteger(
        input?.identity_consistency?.repeat_count,
        defaults.identity_consistency.repeat_count,
      ),
    },
    knowledge_cutoff: {
      enabled: Boolean(input?.knowledge_cutoff?.enabled),
      max_questions: normalizePositiveInteger(
        input?.knowledge_cutoff?.max_questions,
        defaults.knowledge_cutoff.max_questions,
      ),
    },
    long_context: {
      enabled: input?.long_context?.enabled !== false,
      target_input_tokens: normalizePositiveInteger(
        input?.long_context?.target_input_tokens ?? input?.long_context?.target_word_count,
        defaults.long_context.target_input_tokens,
      ),
    },
  };
}

function createFamilyBreakdownEntry() {
  return {
    consistency: {
      total_checked: 0,
      matched: 0,
      mismatched: 0,
      unknown: 0,
    },
    anomalies: {
      low_context_family_count: 0,
    },
    single_request_anomalies: {
      model_drift_count: 0,
      fingerprint_drift_count: 0,
      rebuild_suspected_count: 0,
    },
  };
}

function createTrackedFamilyBreakdown() {
  const breakdown = {};
  for (const family of TRACKED_LOCAL_MODEL_FAMILIES) {
    breakdown[family] = createFamilyBreakdownEntry();
  }
  return breakdown;
}

function calculateConsistencyMatchRatio(consistency) {
  const matched = Number(consistency?.matched || 0);
  const mismatched = Number(consistency?.mismatched || 0);
  const declaredChecked = matched + mismatched;
  return declaredChecked === 0 ? 0 : matched / declaredChecked;
}

function getFamilyBreakdownEntry(monitor, family) {
  if (!TRACKED_LOCAL_MODEL_FAMILIES.has(family)) {
    return null;
  }
  if (!monitor.family_breakdown[family]) {
    monitor.family_breakdown[family] = createFamilyBreakdownEntry();
  }
  return monitor.family_breakdown[family];
}

function buildBlockedBody(pathname, reasoning, statusCode) {
  return JSON.stringify({
    error: {
      message: `codex retry gateway blocked suspicious reasoning response on ${pathname}`,
      type: "codex_retry_gateway",
      code: "reasoning_guard_triggered",
      reasoning_tokens: reasoning,
      status_code: statusCode,
    },
  });
}

function buildGatewayErrorBody(message) {
  return JSON.stringify({
    error: {
      message,
      type: "codex_retry_gateway_error",
      code: "gateway_error",
    },
  });
}

function getSseLineEndingLength(buffer, index, allowTrailingCr = false) {
  const byte = buffer[index];
  if (byte === 0x0a) {
    return 1;
  }
  if (byte !== 0x0d) {
    return 0;
  }
  if (index + 1 >= buffer.length) {
    return allowTrailingCr ? 1 : 0;
  }
  return buffer[index + 1] === 0x0a ? 2 : 1;
}

function findSseEventBoundary(buffer, allowTrailingCr = false) {
  for (let index = 0; index < buffer.length; index += 1) {
    const firstLength = getSseLineEndingLength(buffer, index, allowTrailingCr);
    if (firstLength === 0) {
      continue;
    }
    const secondLength = getSseLineEndingLength(
      buffer,
      index + firstLength,
      allowTrailingCr,
    );
    if (secondLength > 0) {
      return { index, length: firstLength + secondLength };
    }
  }
  return null;
}

function parseSseBlock(block) {
  const lines = block
    .toString("utf8")
    .split(/\r\n|\r|\n/)
    .map((line) => line.trimEnd())
    .filter(Boolean);
  if (lines.length > 0) {
    lines[0] = lines[0].replace(/^\uFEFF/, "");
  }
  const eventType = lines
    .filter((line) => line.startsWith("event:"))
    .map((line) => line.replace(/^event:\s?/, "").trim())
    .filter(Boolean)
    .at(-1) || null;
  const dataLines = lines
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.replace(/^data:\s?/, ""));
  if (dataLines.length === 0) {
    const complete = lines.every((line) =>
      SSE_FIELD_PREFIXES.some((prefix) => line.startsWith(prefix)),
    );
    return { recognized: false, payload: null, done: false, eventType, complete };
  }
  const payloadText = dataLines.join("\n");
  if (payloadText === "[DONE]") {
    return { recognized: true, payload: null, done: true, eventType, complete: true };
  }
  try {
    const parsedPayload = JSON.parse(payloadText);
    const payload =
      eventType &&
      parsedPayload &&
      typeof parsedPayload === "object" &&
      !Array.isArray(parsedPayload) &&
      (typeof parsedPayload.type !== "string" || parsedPayload.type.length === 0)
        ? { ...parsedPayload, type: eventType }
        : parsedPayload;
    return { recognized: true, payload, done: false, eventType, complete: true };
  } catch {
    return { recognized: false, payload: null, done: false, eventType, complete: false };
  }
}

function createSseInspectionState(sseLike = false) {
  return {
    buffer: Buffer.alloc(0),
    bom_pending: true,
    bom_removed_count: 0,
    discarding_oversized_event: false,
    oversized_candidate_event_count: 0,
    oversized_event_count: 0,
    sse_candidate: sseLike,
    sse_like: sseLike,
    unrecognized_event_count: 0,
    saw_done: false,
    eof_incomplete: false,
  };
}

const SSE_FIELD_PREFIXES = ["data:", "event:", "id:", "retry:", ":"];

function bufferCouldBeSseCandidate(buffer, bomPending = false) {
  if (bomPending) {
    return true;
  }
  if (buffer.length === 0) {
    return false;
  }
  const preview = buffer
    .subarray(0, Math.min(buffer.length, 4096))
    .toString("utf8");
  return preview
    .split(/\r\n|\r|\n/)
    .filter((line) => line.length > 0)
    .every((line) =>
      SSE_FIELD_PREFIXES.some((prefix) => prefix.startsWith(line) || line.startsWith(prefix)),
    );
}

function resolveLeadingSseBom(state) {
  if (!state.bom_pending) {
    return;
  }
  const bom = [0xef, 0xbb, 0xbf];
  const compareLength = Math.min(state.buffer.length, bom.length);
  for (let index = 0; index < compareLength; index += 1) {
    if (state.buffer[index] !== bom[index]) {
      state.bom_pending = false;
      return;
    }
  }
  if (state.buffer.length < bom.length) {
    return;
  }
  state.buffer = Buffer.from(state.buffer.subarray(bom.length));
  state.bom_pending = false;
  state.bom_removed_count += 1;
}

function refreshSseCandidateState(state) {
  state.sse_candidate =
    !state.sse_like &&
    bufferCouldBeSseCandidate(state.buffer, state.bom_pending);
}

function beginDiscardingOversizedSseEvent(state) {
  if (state.sse_candidate) {
    state.oversized_candidate_event_count += 1;
  }
  state.discarding_oversized_event = true;
  state.oversized_event_count += 1;
  state.buffer = Buffer.from(state.buffer.subarray(Math.max(0, state.buffer.length - 3)));
}

function consumeDiscardedSseBytes(state, input, startOffset) {
  let offset = startOffset;
  while (offset < input.length) {
    const endOffset = Math.min(input.length, offset + SSE_DISCARD_SCAN_CHUNK_BYTES);
    const piece = input.subarray(offset, endOffset);
    const prefixLength = state.buffer.length;
    const combined = prefixLength > 0
      ? Buffer.concat([state.buffer, piece], prefixLength + piece.length)
      : piece;
    const boundary = findSseEventBoundary(combined);
    if (boundary) {
      const consumedFromPiece = Math.max(
        0,
        boundary.index + boundary.length - prefixLength,
      );
      state.buffer = Buffer.alloc(0);
      state.discarding_oversized_event = false;
      state.sse_candidate = false;
      return offset + consumedFromPiece;
    }
    state.buffer = Buffer.from(combined.subarray(Math.max(0, combined.length - 3)));
    offset = endOffset;
  }
  return offset;
}

function parseSsePayloads(state, chunk) {
  const input = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  const payloads = [];
  let offset = 0;

  while (true) {
    if (state.discarding_oversized_event) {
      if (offset >= input.length) {
        break;
      }
      offset = consumeDiscardedSseBytes(state, input, offset);
      continue;
    }

    const boundary = findSseEventBoundary(state.buffer);
    if (boundary) {
      const block = state.buffer.subarray(0, boundary.index);
      state.buffer = Buffer.from(state.buffer.subarray(boundary.index + boundary.length));
      const parsedBlock = parseSseBlock(block);
      if (parsedBlock.recognized) {
        state.sse_like = true;
      } else {
        state.unrecognized_event_count += 1;
      }
      if (parsedBlock.done) {
        state.saw_done = true;
      }
      if (parsedBlock.payload) {
        payloads.push(parsedBlock.payload);
      }
      refreshSseCandidateState(state);
      continue;
    }

    if (state.buffer.length >= PRE_PROGRESS_BUFFER_LIMIT_BYTES) {
      beginDiscardingOversizedSseEvent(state);
      continue;
    }
    if (offset >= input.length) {
      break;
    }

    const remainingBytes = PRE_PROGRESS_BUFFER_LIMIT_BYTES - state.buffer.length;
    const takeBytes = Math.min(
      remainingBytes,
      SSE_DISCARD_SCAN_CHUNK_BYTES,
      input.length - offset,
    );
    const piece = input.subarray(offset, offset + takeBytes);
    state.buffer = state.buffer.length > 0
      ? Buffer.concat([state.buffer, piece], state.buffer.length + piece.length)
      : Buffer.from(piece);
    resolveLeadingSseBom(state);
    refreshSseCandidateState(state);
    offset += takeBytes;
  }
  return payloads;
}

function flushSsePayloads(state, options = {}) {
  const endOfStream = options.endOfStream === true;
  if (state.discarding_oversized_event) {
    if (endOfStream) state.eof_incomplete = true;
    return [];
  }
  const payloads = [];
  while (true) {
    const boundary = findSseEventBoundary(state.buffer, true);
    if (!boundary) {
      break;
    }
    const block = state.buffer.subarray(0, boundary.index);
    state.buffer = Buffer.from(state.buffer.subarray(boundary.index + boundary.length));
    const parsedBlock = parseSseBlock(block);
    if (parsedBlock.recognized) {
      state.sse_like = true;
    } else {
      state.unrecognized_event_count += 1;
    }
    if (parsedBlock.done) {
      state.saw_done = true;
    }
    if (parsedBlock.payload) {
      payloads.push(parsedBlock.payload);
    }
    refreshSseCandidateState(state);
  }
  if (endOfStream && state.buffer.length > 0) {
    const tail = Buffer.from(state.buffer);
    const tailText = tail.toString("utf8").replace(/^\uFEFF/, "");
    if (tailText.trim().length === 0) {
      state.buffer = Buffer.alloc(0);
    } else {
      const parsedBlock = parseSseBlock(tail);
      if (!parsedBlock.complete) {
        state.eof_incomplete = true;
      } else {
        state.buffer = Buffer.alloc(0);
        if (parsedBlock.recognized) {
          state.sse_like = true;
        }
        if (parsedBlock.done) {
          state.saw_done = true;
        }
        if (parsedBlock.payload) {
          payloads.push(parsedBlock.payload);
        }
        refreshSseCandidateState(state);
      }
    }
  }
  return payloads;
}

function createResponsesSseTerminalState() {
  return {
    sawResponseCompleted: false,
    sawResponseFailed: false,
    sawResponseIncomplete: false,
  };
}

function observeResponsesSseTerminalPayload(state, payload) {
  const eventType = typeof payload?.type === "string" ? payload.type : null;
  const responseStatus =
    typeof payload?.response?.status === "string"
      ? payload.response.status
      : typeof payload?.status === "string"
        ? payload.status
        : null;
  if (eventType === "response.completed") {
    state.sawResponseCompleted = true;
  }
  if (
    eventType === "response.failed" ||
    eventType === "error" ||
    responseStatus === "failed"
  ) {
    state.sawResponseFailed = true;
  }
  if (eventType === "response.incomplete" || responseStatus === "incomplete") {
    state.sawResponseIncomplete = true;
  }
}

function hasExplicitResponseFailureSemantics(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    return false;
  }
  const type = typeof payload.type === "string" ? payload.type.trim().toLowerCase() : "";
  if ([
    "error",
    "response.failed",
    "response.incomplete",
    "response.cancelled",
    "response.canceled",
  ].includes(type)) {
    return true;
  }
  for (const value of [payload.status, payload.response?.status]) {
    const status = typeof value === "string" ? value.trim().toLowerCase() : "";
    if (["error", "failed", "incomplete", "cancelled", "canceled"].includes(status)) {
      return true;
    }
  }
  return Boolean(payload.error || payload.response?.error);
}

function isSuccessfulResponsesNonStreamPayload(payload) {
  return Boolean(
    payload &&
    typeof payload === "object" &&
    !Array.isArray(payload) &&
    !hasExplicitResponseFailureSemantics(payload)
  );
}

function isCleanSuccessfulResponsesSse({
  status,
  terminalState,
  inspectionState,
  clientAborted,
}) {
  return Boolean(
    status >= 200 &&
    status < 300 &&
    terminalState?.sawResponseCompleted &&
    !terminalState?.sawResponseFailed &&
    !terminalState?.sawResponseIncomplete &&
    !inspectionState?.eof_incomplete &&
    !inspectionState?.discarding_oversized_event &&
    inspectionState?.buffer?.length === 0 &&
    !clientAborted
  );
}

function padDatePart(value) {
  return String(value).padStart(2, "0");
}

function toLocalDateKey(value = Date.now()) {
  const date = value instanceof Date ? value : new Date(value);
  return `${date.getFullYear()}-${padDatePart(date.getMonth() + 1)}-${padDatePart(date.getDate())}`;
}

function normalizeDateKeyInput(value) {
  const text = typeof value === "string" ? value.trim() : "";
  return /^\d{4}-\d{2}-\d{2}$/.test(text) ? text : null;
}

function isDateKeyWithinRange(dateKey, dateFrom, dateTo) {
  if (!dateKey) {
    return false;
  }
  if (dateFrom && dateKey < dateFrom) {
    return false;
  }
  if (dateTo && dateKey > dateTo) {
    return false;
  }
  return true;
}

function toIsoStringOrNull(value) {
  return Number.isFinite(value) ? new Date(value).toISOString() : null;
}

function roundMetric(value, digits = 2) {
  if (!Number.isFinite(value)) {
    return null;
  }
  return Number(value.toFixed(digits));
}

function averageMetric(values, selector) {
  let total = 0;
  let count = 0;
  for (const value of values) {
    const numeric = Number(selector(value));
    if (Number.isFinite(numeric)) {
      total += numeric;
      count += 1;
    }
  }
  return count === 0 ? null : total / count;
}

function truncateText(value, maxLength = 320) {
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.replace(/\s+/g, " ").trim();
  if (!normalized) {
    return null;
  }
  if (normalized.length <= maxLength) {
    return normalized;
  }
  return `${normalized.slice(0, Math.max(1, maxLength - 1))}…`;
}

function sha256Buffer(buffer) {
  return crypto.createHash("sha256").update(buffer).digest("hex");
}

function sanitizeRequestHeaders(headers = {}) {
  const sanitized = {};
  for (const [rawKey, rawValue] of Object.entries(headers || {})) {
    const key = `${rawKey || ""}`.trim().toLowerCase();
    if (!key) {
      continue;
    }
    if (
      key === "authorization" ||
      key === "cookie" ||
      key === "set-cookie" ||
      key === "host" ||
      key === "content-length" ||
      key === "connection" ||
      key === "transfer-encoding"
    ) {
      continue;
    }
    if (Array.isArray(rawValue)) {
      sanitized[key] = rawValue
        .map((value) => `${value ?? ""}`.trim())
        .filter(Boolean)
        .join(", ");
      continue;
    }
    const value = `${rawValue ?? ""}`.trim();
    if (!value) {
      continue;
    }
    sanitized[key] = value;
  }
  return sanitized;
}

function getHeaderValue(headers = {}, targetKey) {
  const normalizedTarget = `${targetKey || ""}`.trim().toLowerCase();
  if (!normalizedTarget) {
    return "";
  }
  for (const [rawKey, rawValue] of Object.entries(headers || {})) {
    if (`${rawKey || ""}`.trim().toLowerCase() !== normalizedTarget) {
      continue;
    }
    if (Array.isArray(rawValue)) {
      return rawValue.map((value) => `${value ?? ""}`.trim()).filter(Boolean).join(", ");
    }
    return `${rawValue ?? ""}`.trim();
  }
  return "";
}

function normalizeCodexTurnIdentifier(value) {
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim();
  if (
    !normalized ||
    normalized.length > CODEX_TURN_IDENTIFIER_LIMIT ||
    /[\u0000-\u001f\u007f-\u009f]/.test(normalized)
  ) {
    return null;
  }
  return normalized;
}

function parseCodexTurnMetadataHeader(headers = {}) {
  const rawValue = getHeaderValue(headers, "x-codex-turn-metadata");
  if (!rawValue || rawValue.length > CODEX_TURN_METADATA_HEADER_LIMIT) {
    return null;
  }
  try {
    const parsed = JSON.parse(rawValue);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? parsed
      : null;
  } catch {
    return null;
  }
}

function extractCodexTurnIdentifiers(headers = {}, requestJson = null) {
  const headerMetadata = parseCodexTurnMetadataHeader(headers);
  const bodyMetadata =
    requestJson?.metadata &&
    typeof requestJson.metadata === "object" &&
    !Array.isArray(requestJson.metadata)
      ? requestJson.metadata
      : null;
  return {
    session_id:
      normalizeCodexTurnIdentifier(headerMetadata?.session_id) ||
      normalizeCodexTurnIdentifier(bodyMetadata?.session_id),
    turn_id:
      normalizeCodexTurnIdentifier(headerMetadata?.turn_id) ||
      normalizeCodexTurnIdentifier(bodyMetadata?.turn_id),
  };
}

function includesAnyContextCompactionMarker(value) {
  const normalized = `${value || ""}`.trim().toLowerCase();
  return Boolean(normalized) && CONTEXT_COMPACTION_MARKERS.some((marker) => normalized.includes(marker));
}

function stringifyRequestKindSignal(value) {
  if (value === null || value === undefined) {
    return "";
  }
  return typeof value === "object" ? JSON.stringify(value) : `${value}`;
}

function detectRequestKind(headers = {}, requestJson = null) {
  const headerSignals = [
    getHeaderValue(headers, "x-codex-request-kind"),
    getHeaderValue(headers, "x-codex-purpose"),
    getHeaderValue(headers, "x-codex-turn-metadata"),
  ].join(" ");
  if (includesAnyContextCompactionMarker(headerSignals)) {
    return REQUEST_KIND_CONTEXT_COMPACTION;
  }

  const metadataSignals = [
    requestJson?.metadata,
    requestJson?.codex_request_kind,
    requestJson?.request_kind,
    requestJson?.purpose,
  ]
    .map(stringifyRequestKindSignal)
    .join(" ");
  return includesAnyContextCompactionMarker(metadataSignals)
    ? REQUEST_KIND_CONTEXT_COMPACTION
    : REQUEST_KIND_NORMAL;
}

function createReasoningBehaviorState() {
  return {
    started_at: new Date().toISOString(),
    next_sample_sequence: 1,
    next_request_sequence: 1,
    next_export_job_sequence: 1,
    recent_samples: [],
    daily_buffers: new Map(),
    daily_inflight_batches: new Map(),
    daily_cache: new Map(),
    daily_cache_bytes: new Map(),
    daily_cache_bytes_total: 0,
    daily_loaded: new Set(),
    daily_load_promises: new Map(),
    daily_write_queues: new Map(),
    daily_buffer_bytes: new Map(),
    buffered_bytes_total: 0,
    dropped_sample_count: 0,
    last_memory_warning_at_ms: 0,
    flush_retry_timers: new Map(),
    flush_retry_delays: new Map(),
    flush_timers: new Map(),
    export_jobs: new Map(),
    last_flush_at: null,
    last_flush_error: null,
  };
}

function createHistoricalImportState() {
  return {
    next_job_sequence: 1,
    jobs: new Map(),
    last_summary: null,
  };
}

function createInterceptErrorStore() {
  return {
    persistence_enabled: true,
    records: [],
    records_by_attempt_id: new Map(),
    generation: 0,
    persisted_generation: 0,
    write_queue: Promise.resolve(),
    write_scheduled: false,
    write_requested: false,
    pending_record_count: 0,
    pending_byte_count: 0,
    write_timer: null,
    retry_timer: null,
    retry_delay_ms: 0,
    last_persisted_at: null,
    last_error_at: null,
    degraded: false,
    pruned_records: 0,
    memory_limited_records: 0,
    memory_bytes: 0,
  };
}

function getInterceptErrorPersistenceLimits(runtime) {
  return runtime.config?.observability?.intercept_errors ||
    DEFAULT_CONFIG.observability.intercept_errors;
}

function isInterceptErrorPersistenceEnabled(runtime) {
  return shouldPersistObservability(runtime);
}

function nextReasoningSampleId(state) {
  const sequence = state.next_sample_sequence;
  state.next_sample_sequence += 1;
  return `reasoning_sample_${Date.now()}_${sequence}`;
}

function nextGatewayRequestId(state) {
  const sequence = state.next_request_sequence;
  state.next_request_sequence += 1;
  return `gateway_request_${Date.now()}_${sequence}`;
}

function createStructureAccumulator() {
  return {
    event_type_counts: {},
    response_item_type_counts: {},
    has_commentary: false,
    has_final_answer: false,
    has_tool_call: false,
    has_output_text: false,
    has_reasoning_item: false,
  };
}

function incrementObjectCounter(counter, key) {
  if (!key) {
    return;
  }
  counter[key] = (counter[key] || 0) + 1;
}

function markVisibleContent(structure) {
  structure.has_final_answer = true;
  structure.has_output_text = true;
}

function inspectContentEntryForStructure(entry, structure) {
  const contentType = normalizeNonEmptyString(entry?.type);
  if (contentType) {
    if (contentType.includes("commentary")) {
      structure.has_commentary = true;
    }
    if (contentType.includes("tool_call") || contentType.includes("function_call")) {
      structure.has_tool_call = true;
    }
    if (contentType.includes("output_text") || contentType.includes("text")) {
      const textValue =
        typeof entry?.text === "string"
          ? entry.text
          : typeof entry?.output_text === "string"
            ? entry.output_text
            : typeof entry?.content === "string"
              ? entry.content
              : null;
      if (textValue && textValue.trim()) {
        markVisibleContent(structure);
      }
    }
  }
  if (typeof entry?.text === "string" && entry.text.trim()) {
    markVisibleContent(structure);
  }
  if (typeof entry?.output_text === "string" && entry.output_text.trim()) {
    markVisibleContent(structure);
  }
}

function inspectOutputItemForStructure(item, structure) {
  const itemType = normalizeNonEmptyString(item?.type) || "unknown";
  incrementObjectCounter(structure.response_item_type_counts, itemType);
  if (itemType.includes("reasoning")) {
    structure.has_reasoning_item = true;
  }
  if (itemType.includes("commentary")) {
    structure.has_commentary = true;
  }
  if (
    itemType.includes("tool_call") ||
    itemType.includes("function_call") ||
    itemType.includes("tool")
  ) {
    structure.has_tool_call = true;
  }
  if (typeof item?.text === "string" && item.text.trim()) {
    markVisibleContent(structure);
  }
  if (typeof item?.output_text === "string" && item.output_text.trim()) {
    markVisibleContent(structure);
  }
  if (Array.isArray(item?.content)) {
    for (const contentEntry of item.content) {
      inspectContentEntryForStructure(contentEntry, structure);
    }
  }
}

function applyStructureSignalsFromPayload(payload, structure, { fromStream = false } = {}) {
  const eventType = normalizeNonEmptyString(payload?.type);
  if (fromStream && eventType) {
    incrementObjectCounter(structure.event_type_counts, eventType);
  }
  if (eventType && eventType.includes("commentary")) {
    structure.has_commentary = true;
  }
  if (
    eventType &&
    (eventType.includes("tool_call") || eventType.includes("function_call"))
  ) {
    structure.has_tool_call = true;
  }
  if (
    eventType &&
    (eventType.includes("output_text.delta") ||
      eventType.includes("message.delta") ||
      eventType.includes("content.delta"))
  ) {
    const deltaText =
      typeof payload?.delta === "string"
        ? payload.delta
        : typeof payload?.text === "string"
          ? payload.text
          : typeof payload?.content === "string"
            ? payload.content
            : payload?.choices?.some((choice) => typeof choice?.delta?.content === "string")
              ? payload.choices.map((choice) => choice?.delta?.content || "").join("")
              : "";
    if (deltaText.trim()) {
      markVisibleContent(structure);
    }
  }
  if (Array.isArray(payload?.choices)) {
    for (const choice of payload.choices) {
      if (typeof choice?.delta?.content === "string" && choice.delta.content.trim()) {
        markVisibleContent(structure);
      }
      if (typeof choice?.message?.content === "string" && choice.message.content.trim()) {
        markVisibleContent(structure);
      }
    }
  }
  if (typeof payload?.output_text === "string" && payload.output_text.trim()) {
    markVisibleContent(structure);
  }
  if (payload?.item && typeof payload.item === "object") {
    inspectOutputItemForStructure(payload.item, structure);
  }
  const outputCollections = [payload?.output, payload?.response?.output];
  for (const outputItems of outputCollections) {
    if (!Array.isArray(outputItems)) {
      continue;
    }
    for (const item of outputItems) {
      inspectOutputItemForStructure(item, structure);
    }
  }
}

function finalizeStructureSignals(sample, structure) {
  sample.event_type_counts = { ...structure.event_type_counts };
  sample.response_item_type_counts = { ...structure.response_item_type_counts };
  sample.has_commentary = Boolean(structure.has_commentary);
  sample.commentary_observed = sample.has_commentary;
  sample.commentary_not_observed = !sample.commentary_observed;
  sample.has_final_answer = Boolean(structure.has_final_answer);
  sample.has_tool_call = Boolean(structure.has_tool_call);
  sample.has_output_text = Boolean(structure.has_output_text);
  sample.has_reasoning_item = Boolean(structure.has_reasoning_item);
  sample.final_answer_only =
    sample.has_final_answer &&
    !sample.has_commentary &&
    !sample.has_tool_call &&
    !sample.has_reasoning_item;
}

function buildRequestSummary(bodyBuffer, headers) {
  return {
    body_bytes: bodyBuffer.length,
    body_sha256: sha256Buffer(bodyBuffer),
    sanitized_headers: sanitizeRequestHeaders(headers),
  };
}

function buildRequestPayloadExcerpt(bodyBuffer) {
  const parsed = parseJsonSafely(bodyBuffer);
  if (parsed) {
    return truncateText(JSON.stringify(stripEncryptedContent(parsed)), 500);
  }
  const text = bodyBuffer.toString("utf8");
  return truncateText(redactEncryptedContentText(text), 500);
}

function buildFailureSummary(error, responsePayload = null) {
  const responseError = responsePayload?.error && typeof responsePayload.error === "object"
    ? responsePayload.error
    : responsePayload?.response?.error && typeof responsePayload.response.error === "object"
      ? responsePayload.response.error
      : responsePayload?.type === "error" && typeof responsePayload === "object"
        ? responsePayload
        : null;
  if (responseError) {
    const errorType = normalizeNonEmptyString(responseError.type);
    const errorCode = normalizeNonEmptyString(responseError.code);
    const errorMessage = normalizeNonEmptyString(responseError.message);
    if (errorType || errorCode || errorMessage) {
      return {
        type: errorType,
        code: errorCode,
        message: errorMessage,
      };
    }
  }
  return {
    type: normalizeNonEmptyString(error?.errorType || error?.name),
    code: normalizeNonEmptyString(error?.code),
    message: truncateText(`${error?.message || error || ""}`),
  };
}

function responsePayloadIncludesText(payload, bodyBuffer, predicate) {
  const parts = [];
  if (payload) {
    try {
      parts.push(JSON.stringify(payload));
    } catch {
      // ignore circular or non-serializable test payloads
    }
  }
  if (bodyBuffer?.length) {
    parts.push(bodyBuffer.toString("utf8"));
  }
  return parts.some((part) => predicate(String(part).toLowerCase()));
}

// 拦截记录只保留实际触发策略的上游错误响应预览，不采集请求正文或正常响应。
function buildInterceptErrorContentPreview(bodyBuffer, contentType, totalBytes = bodyBuffer?.length) {
  if (!Buffer.isBuffer(bodyBuffer)) {
    return null;
  }
  const captured = bodyBuffer.subarray(
    0,
    Math.min(bodyBuffer.length, REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES),
  );
  return buildRequestLinkContentPreview(captured, {
    contentType,
    totalBytes,
    complete: true,
  });
}

// 流式策略错误只保留触发策略的事件，不把同一流前面的正常输出写入错误库。
function buildInterceptErrorStreamContentPreview(contentType, errorPayload) {
  const errorText = typeof errorPayload === "string"
    ? errorPayload
    : errorPayload && typeof errorPayload === "object"
      ? JSON.stringify(errorPayload)
      : "";
  if (!errorText) {
    return null;
  }
  const encodedError = Buffer.from(errorText, "utf8");
  const capturedError = encodedError.subarray(
    0,
    Math.min(encodedError.length, REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES),
  );
  return buildRequestLinkContentPreview(capturedError, {
    contentType: contentType || "application/json; charset=utf-8",
    totalBytes: encodedError.length,
    complete: true,
  });
}

function normalizeUpstreamErrorDiscriminator(value) {
  return typeof value === "string" ? value.trim().toLowerCase() : "";
}

function payloadHasUpstreamCapacityErrorCode(payload) {
  if (!payload || typeof payload !== "object") {
    return false;
  }
  const errorCodes = [
    payload?.error?.code,
    payload?.response?.error?.code,
    payload?.type === "error" ? payload?.code : null,
  ];
  if (
    errorCodes.some((code) =>
      typeof code === "string" && UPSTREAM_CAPACITY_ERROR_CODES.has(code),
    )
  ) {
    return true;
  }
  return payload?.error?.codex_error_info === CODEX_CAPACITY_ERROR_INFO;
}

function payloadIncludesUpstreamCapacityMessage(payload) {
  const exactMessage = UPSTREAM_CAPACITY_ERROR_MESSAGE.toLowerCase();
  return responsePayloadIncludesText(payload, null, (text) =>
    text.includes(exactMessage) ||
    (
      text.includes("selected model is at capacity") &&
      text.includes("try a different model")
    ),
  );
}

function isUpstreamCapacitySsePayload(payload) {
  const eventType = normalizeUpstreamErrorDiscriminator(payload?.type);
  if (!["response.failed", "error", "task_complete"].includes(eventType)) {
    return false;
  }
  return payloadHasUpstreamCapacityErrorCode(payload) ||
    payloadIncludesUpstreamCapacityMessage(payload);
}

function isUpstreamCapacityErrorResponse(upstreamResponse, parsedPayload, bodyBuffer) {
  if (!upstreamResponse) {
    return false;
  }
  const payload = parsedPayload || parseJsonSafely(bodyBuffer);
  if (isUpstreamCapacitySsePayload(payload) || payloadHasUpstreamCapacityErrorCode(payload)) {
    return true;
  }
  return upstreamResponse.status >= 400 && (
    payloadIncludesUpstreamCapacityMessage(payload) ||
    responsePayloadIncludesText(null, bodyBuffer, (text) => {
      const exactMessage = UPSTREAM_CAPACITY_ERROR_MESSAGE.toLowerCase();
      return text.includes(exactMessage) ||
        (
          text.includes("selected model is at capacity") &&
          text.includes("try a different model")
        );
    })
  );
}

function isUpstreamUnavailableErrorResponse(upstreamResponse) {
  const status = upstreamResponse?.status;
  return status === 502 || status === 503;
}

function extractPayloadErrorMessage(payload) {
  if (!payload || typeof payload !== "object") {
    return null;
  }
  for (const value of [
    payload?.error?.message,
    payload?.response?.error?.message,
  ]) {
    const message = normalizeNonEmptyString(value);
    if (message) {
      return message;
    }
  }
  return null;
}

function isStructuredErrorMessageSsePayload(payload) {
  const eventType = normalizeUpstreamErrorDiscriminator(payload?.type);
  return ["response.failed", "error", "task_complete"].includes(eventType) &&
    Boolean(extractPayloadErrorMessage(payload));
}

function buildStatusRetryPolicy(config, configKey, trigger, reasonHeader, errorCode, message) {
  const retryConfig = normalizeRetryPolicyConfig(
    config?.[configKey],
    DEFAULT_CONFIG[configKey],
    configKey,
  );
  const retryEnabled = retryConfig.enabled && retryConfig.max_retries > 0;
  return {
    trigger,
    action: retryEnabled
      ? UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH
      : UPSTREAM_ERROR_ACTION_PASS_THROUGH,
    reasonHeader,
    errorCode,
    message,
    retry_budget: "dedicated",
    max_retries: retryConfig.max_retries,
    retry_interval_ms: retryConfig.interval_ms,
  };
}

function markReasoningSampleFirstChunk(sample, timestampMs = Date.now()) {
  if (!sample || Number.isFinite(sample.first_stream_chunk_at_ms)) {
    return;
  }
  sample.first_stream_chunk_at_ms = timestampMs;
  sample.first_stream_chunk_at = toIsoStringOrNull(timestampMs);
}

function markReasoningSampleFirstContent(sample, timestampMs = Date.now()) {
  if (!sample || Number.isFinite(sample.first_content_at_ms)) {
    return;
  }
  sample.first_content_at_ms = timestampMs;
  sample.first_content_at = toIsoStringOrNull(timestampMs);
}

function markReasoningSampleFirstProgress(sample, timestampMs = Date.now()) {
  if (!sample || Number.isFinite(sample.first_progress_at_ms)) {
    return;
  }
  sample.first_progress_at_ms = timestampMs;
  sample.first_progress_at = toIsoStringOrNull(timestampMs);
}

function markReasoningSampleClientHeadersSent(sample, timestampMs = Date.now()) {
  if (!sample || Number.isFinite(sample.client_headers_sent_at_ms)) {
    return;
  }
  sample.client_headers_sent_at_ms = timestampMs;
  sample.client_headers_sent_at = toIsoStringOrNull(timestampMs);
}

function markReasoningSampleClientWrite(sample, timestampMs = Date.now()) {
  if (!sample) {
    return;
  }
  sample.response_forwarding_started = true;
  if (Number.isFinite(sample.client_first_write_at_ms)) {
    return;
  }
  sample.client_first_write_at_ms = timestampMs;
  sample.client_first_write_at = toIsoStringOrNull(timestampMs);
}

function markReasoningSampleFinalChunk(sample, timestampMs = Date.now()) {
  if (!sample) {
    return;
  }
  sample.final_chunk_at_ms = timestampMs;
  sample.final_chunk_at = toIsoStringOrNull(timestampMs);
}

function payloadHasVisibleContent(payload) {
  const structure = createStructureAccumulator();
  applyStructureSignalsFromPayload(payload, structure, { fromStream: true });
  return Boolean(structure.has_output_text || structure.has_final_answer);
}

function payloadHasMeaningfulProgress(payload) {
  const structure = createStructureAccumulator();
  applyStructureSignalsFromPayload(payload, structure, { fromStream: true });
  const hasNonEmptyCommentaryText = [
    payload?.delta,
    payload?.text,
    payload?.content,
    payload?.output_text,
  ].some((value) => typeof value === "string" && value.trim());
  return Boolean(
    structure.has_output_text ||
    structure.has_final_answer ||
    (structure.has_commentary && hasNonEmptyCommentaryText) ||
    structure.has_tool_call
  );
}

function classifyUpstreamErrorPolicy(config, upstreamResponse, parsedPayload, bodyBuffer) {
  if (isUpstreamCapacityErrorResponse(upstreamResponse, parsedPayload, bodyBuffer)) {
    const policy = buildStatusRetryPolicy(
      config,
      "capacity_retry",
      "capacity",
      "upstream-capacity",
      "upstream_capacity_policy_triggered",
      "上游模型容量不足，gateway 已按 Capacity 策略处理。",
    );
    policy.action = normalizeUpstreamErrorAction(
      config?.capacity_error_action,
      policy.action,
    );
    return policy;
  }
  if (upstreamResponse?.status === 429) {
    const policy = buildStatusRetryPolicy(
      config,
      "http_429_retry",
      "http_429",
      "upstream-rate-limited",
      "upstream_rate_limit_policy_triggered",
      "上游返回 HTTP 429，gateway 已按限流策略处理。",
    );
    policy.action = normalizeUpstreamErrorAction(
      config?.http_429_action,
      policy.action,
    );
    return policy;
  }
  if (isUpstreamUnavailableErrorResponse(upstreamResponse)) {
    return buildStatusRetryPolicy(
      config,
      "upstream_unavailable_retry",
      "upstream_unavailable",
      "upstream-unavailable",
      "upstream_unavailable_policy_triggered",
      "上游服务暂时不可用，gateway 已按上游不可用策略处理。",
    );
  }
  if (upstreamResponse?.status >= 400 && upstreamResponse.status < 500) {
    return buildStatusRetryPolicy(
      config,
      "http_4xx_retry",
      "http_4xx",
      "upstream-4xx",
      "upstream_4xx_policy_triggered",
      "上游返回 4xx 状态码，gateway 已按 4xx 策略处理。",
    );
  }
  if (upstreamResponse?.status >= 500 && upstreamResponse.status < 600) {
    return buildStatusRetryPolicy(
      config,
      "http_5xx_retry",
      "http_5xx",
      "upstream-5xx",
      "upstream_5xx_policy_triggered",
      "上游返回 5xx 状态码，gateway 已按 5xx 策略处理。",
    );
  }
  if (extractPayloadErrorMessage(parsedPayload || parseJsonSafely(bodyBuffer))) {
    return buildStatusRetryPolicy(
      config,
      "error_message_retry",
      "error_message",
      "upstream-error-message",
      "upstream_error_message_policy_triggered",
      "上游返回结构化 error.message，gateway 已按兜底策略处理。",
    );
  }
  return null;
}

function buildTransportUpstreamUnavailablePolicy(config) {
  const policy = buildStatusRetryPolicy(
    config,
    "upstream_unavailable_retry",
    "upstream_unavailable",
    "upstream-unavailable",
    "upstream_unavailable_policy_triggered",
    "上游服务暂时不可用，gateway 已按上游不可用策略处理。",
  );
  policy.action = actionRequestsRetry(policy.action)
    ? UPSTREAM_ERROR_ACTION_RETRY_THEN_502
    : UPSTREAM_ERROR_ACTION_RETURN_502;
  return policy;
}

function actionRequestsRetry(action) {
  return (
    action === UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH ||
    action === UPSTREAM_ERROR_ACTION_RETRY_THEN_502
  );
}

function actionExhaustsTo502(action) {
  return (
    action === UPSTREAM_ERROR_ACTION_RETURN_502 ||
    action === UPSTREAM_ERROR_ACTION_RETRY_THEN_502
  );
}

function getUpstreamPolicyRetryState(policy, requestTracking) {
  if (policy?.retry_budget === "dedicated") {
    const used = Number(requestTracking?.upstream_policy_retry_attempts?.[policy.trigger] || 0);
    const maxRetries = Math.max(0, Number(policy.max_retries || 0));
    return {
      used,
      remaining: Math.max(0, maxRetries - used),
    };
  }
  return {
    used: Number(requestTracking?.guardRetryAttemptsUsed || 0),
    remaining: Math.max(0, Number(requestTracking?.guardRetryRemaining || 0)),
  };
}

function getUpstreamPolicyLogPrefix(trigger) {
  return {
    capacity: "upstream-capacity",
    http_429: "upstream-429",
    upstream_unavailable: "upstream-unavailable",
    http_4xx: "upstream-4xx",
    http_5xx: "upstream-5xx",
    error_message: "upstream-error-message",
  }[trigger] || "upstream-policy";
}

function parseRetryAfterMs(rawValue, nowMs = Date.now()) {
  if (rawValue === undefined || rawValue === null) {
    return null;
  }
  const text = `${rawValue}`.trim();
  if (!text) {
    return null;
  }
  if (/^\d+(?:\.\d+)?$/.test(text)) {
    const seconds = Number(text);
    return Number.isFinite(seconds) ? Math.max(0, Math.round(seconds * 1000)) : null;
  }
  const timestampMs = Date.parse(text);
  return Number.isFinite(timestampMs) ? Math.max(0, timestampMs - nowMs) : null;
}

function resolveUpstreamPolicyRetryDelay(policy, upstreamResponse, attemptIndex) {
  if (policy?.retry_budget === "dedicated") {
    const retryDelayMs = Math.max(0, Number(policy.retry_interval_ms || 0));
    return {
      retryAfterRaw: null,
      retryAfterMs: null,
      retryDelayMs,
      delayAllowed: retryDelayMs <= MAX_TIMER_DELAY_MS,
    };
  }
  if (upstreamResponse?.status !== 429) {
    return {
      retryAfterRaw: null,
      retryAfterMs: null,
      retryDelayMs: 0,
      delayAllowed: true,
    };
  }
  const retryAfterRaw = upstreamResponse.headers.get("retry-after");
  const retryAfterMs = parseRetryAfterMs(retryAfterRaw);
  if (Number.isFinite(retryAfterMs)) {
    return {
      retryAfterRaw,
      retryAfterMs,
      retryDelayMs: retryAfterMs,
      delayAllowed: retryAfterMs <= MAX_RETRY_AFTER_MS,
    };
  }
  const cappedBackoffMs = Math.min(30_000, 1000 * 2 ** Math.max(0, attemptIndex));
  return {
    retryAfterRaw,
    retryAfterMs: null,
    retryDelayMs: Math.floor(Math.random() * (cappedBackoffMs + 1)),
    delayAllowed: true,
  };
}

function buildUpstreamPolicyErrorBody(policy, requestTracking) {
  const retryState = getUpstreamPolicyRetryState(policy, requestTracking);
  return JSON.stringify({
    error: {
      type: "codex_retry_gateway_upstream_policy_error",
      code: policy.errorCode,
      message: policy.message,
    },
    retry_attempt_index: retryState.used,
    retry_attempts_used: retryState.used,
    retry_attempts_remaining: retryState.remaining,
  });
}

function createResponseInspectionLimitError(limitBytes) {
  const error = new Error(`SSE event exceeds inspection limit: ${limitBytes} bytes`);
  error.code = "response_inspection_limit_exceeded";
  return error;
}

function buildResponseInspectionLimitBody(pathname, limitBytes) {
  return JSON.stringify({
    error: {
      message: `codex retry gateway could not safely inspect an oversized SSE event on ${pathname}`,
      type: "codex_retry_gateway_error",
      code: "response_inspection_limit_exceeded",
      inspection_limit_bytes: limitBytes,
    },
  });
}

function waitForRetryDelay(delayMs, signal) {
  if (!Number.isFinite(delayMs) || delayMs <= 0) {
    return Promise.resolve(!signal?.aborted);
  }
  return new Promise((resolve) => {
    let settled = false;
    const finish = (completed) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      resolve(completed);
    };
    const onAbort = () => finish(false);
    const timer = setTimeout(() => finish(true), delayMs);
    if (signal?.aborted) {
      finish(false);
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function waitForRetryDispatchTurn() {
  return new Promise((resolve) => {
    setImmediate(() => setImmediate(resolve));
  });
}

function completeReasoningBehaviorSample({
  runtime,
  sample,
  structure,
  modelContext,
  finalAction,
  clientHttpStatus = null,
  matchedCurrentRule = false,
  blockedByGateway = false,
  failureSummary = null,
  upstreamErrorContent = null,
  requestFinishedAtMs = null,
  latestLogSeq = null,
}) {
  applyModelContextToReasoningSample(sample, modelContext);
  finalizeReasoningBehaviorSample(sample, structure, {
    final_action: finalAction,
    client_http_status: clientHttpStatus,
    matched_current_rule: matchedCurrentRule,
    blocked_by_gateway: blockedByGateway,
    failure_summary: failureSummary,
    upstream_error_content: upstreamErrorContent,
    request_finished_at_ms: Number.isFinite(requestFinishedAtMs)
      ? requestFinishedAtMs
      : undefined,
    latest_log_seq: Number.isInteger(latestLogSeq)
      ? latestLogSeq
      : runtime.monitor.next_log_seq - 1,
  });
  recordReasoningBehaviorSample(runtime, sample);
}

function createAttemptLatencyGuard(
  config,
  requestTracking,
  abortController,
  attemptStartedAtMs = Date.now(),
) {
  const latencyConfig = config?.latency_guard || DEFAULT_CONFIG.latency_guard;
  let firstProgressTimer = null;
  let firstProgressDeadlineAtMs = null;
  let totalDeadlineTimer = null;
  let timeoutPhase = null;
  let timeoutLimitMs = null;

  const triggerTimeout = (phase, limitMs) => {
    if (timeoutPhase) {
      return;
    }
    timeoutPhase = phase;
    timeoutLimitMs = limitMs;
    abortController.abort();
  };

  if (latencyConfig.enabled) {
    if (latencyConfig.first_progress_timeout_ms > 0) {
      firstProgressDeadlineAtMs =
        attemptStartedAtMs + latencyConfig.first_progress_timeout_ms;
      const firstProgressRemainingMs = Math.max(
        0,
        firstProgressDeadlineAtMs - Date.now(),
      );
      firstProgressTimer = setTimeout(
        () => triggerTimeout("first_progress", latencyConfig.first_progress_timeout_ms),
        firstProgressRemainingMs,
      );
      firstProgressTimer.unref?.();
    }
    if (
      latencyConfig.total_timeout_ms > 0 &&
      Number.isFinite(requestTracking?.total_deadline_at_ms)
    ) {
      const remainingMs = Math.max(0, requestTracking.total_deadline_at_ms - Date.now());
      totalDeadlineTimer = setTimeout(
        () => triggerTimeout("total", latencyConfig.total_timeout_ms),
        remainingMs,
      );
      totalDeadlineTimer.unref?.();
    }
  }

  const expireFirstProgressDeadlineIfNeeded = () => {
    if (
      !timeoutPhase &&
      firstProgressTimer &&
      Number.isFinite(firstProgressDeadlineAtMs) &&
      Date.now() >= firstProgressDeadlineAtMs
    ) {
      triggerTimeout("first_progress", latencyConfig.first_progress_timeout_ms);
    }
    return timeoutPhase === "first_progress";
  };

  return {
    get timeoutPhase() {
      return timeoutPhase;
    },
    get timeoutLimitMs() {
      return timeoutLimitMs;
    },
    expireTotalDeadlineIfNeeded(options = {}) {
      const nowMs = Number.isFinite(options.nowMs) ? options.nowMs : Date.now();
      if (
        latencyConfig.enabled &&
        latencyConfig.total_timeout_ms > 0 &&
        Number.isFinite(requestTracking?.total_deadline_at_ms) &&
        nowMs >= requestTracking.total_deadline_at_ms
      ) {
        if (!timeoutPhase || options.overrideExisting === true) {
          timeoutPhase = "total";
          timeoutLimitMs = latencyConfig.total_timeout_ms;
          abortController.abort();
        }
      }
      return timeoutPhase === "total";
    },
    expireFirstProgressDeadlineIfNeeded,
    markFirstProgress() {
      if (expireFirstProgressDeadlineIfNeeded() || timeoutPhase) {
        return false;
      }
      if (firstProgressTimer) {
        clearTimeout(firstProgressTimer);
        firstProgressTimer = null;
      }
      firstProgressDeadlineAtMs = null;
      return true;
    },
    endFirstProgressWindow() {
      if (expireFirstProgressDeadlineIfNeeded() || timeoutPhase) {
        return false;
      }
      if (firstProgressTimer) {
        clearTimeout(firstProgressTimer);
        firstProgressTimer = null;
      }
      firstProgressDeadlineAtMs = null;
      return true;
    },
    clear() {
      if (firstProgressTimer) {
        clearTimeout(firstProgressTimer);
        firstProgressTimer = null;
      }
      firstProgressDeadlineAtMs = null;
      if (totalDeadlineTimer) {
        clearTimeout(totalDeadlineTimer);
        totalDeadlineTimer = null;
      }
    },
  };
}

function buildLatencyTimeoutErrorBody(phase, limitMs, requestTracking) {
  const isFirstProgress = phase === "first_progress";
  return JSON.stringify({
    error: {
      type: "codex_retry_gateway_upstream_policy_error",
      code: isFirstProgress ? "upstream_first_progress_timeout" : "upstream_total_timeout",
      message: isFirstProgress
        ? "上游未在限定时间内产生首个有效输出。"
        : "上游响应超过本次请求的总 deadline。",
    },
    retry_attempt_index: requestTracking?.guardRetryAttemptsUsed ?? 0,
    retry_attempts_used: requestTracking?.guardRetryAttemptsUsed ?? 0,
    retry_attempts_remaining: requestTracking?.guardRetryRemaining ?? 0,
    timeout_limit_ms: limitMs,
    timeout_phase: phase,
  });
}

function handleAttemptLatencyTimeout({
  runtime,
  config,
  monitor,
  pathname,
  requestTracking,
  modelContext,
  reasoningSample,
  structureAccumulator,
  res,
  latencyGuard,
  upstreamStatus = null,
  errorPayload = null,
  blockedResponseAlreadyRecorded = false,
  modelInsightsAlreadyFinalized = false,
  transportFailure = false,
}) {
  const phase = latencyGuard.timeoutPhase;
  const limitMs = latencyGuard.timeoutLimitMs;
  const trigger = phase === "first_progress" ? "first_progress_timeout" : "total_timeout";
  const forwardingStarted = reasoningSample.response_forwarding_started || res.headersSent;
  const firstProgressAction = config.latency_guard.first_progress_action;
  const totalRemainingMs = Number.isFinite(requestTracking?.total_deadline_at_ms)
    ? requestTracking.total_deadline_at_ms - Date.now()
    : Number.POSITIVE_INFINITY;
  const canRetry =
    phase === "first_progress" &&
    firstProgressAction === UPSTREAM_ERROR_ACTION_RETRY_THEN_502 &&
    requestTracking?.guardRetryRemaining > 0 &&
    totalRemainingMs > 0 &&
    !forwardingStarted;

  reasoningSample.timeout_phase = phase;
  reasoningSample.timeout_limit_ms = limitMs;
  reasoningSample.policy_trigger = trigger;
  reasoningSample.policy_action = phase === "first_progress" ? firstProgressAction : "return_502";
  reasoningSample.retry_trigger = canRetry ? trigger : null;
  reasoningSample.retry_delay_ms = canRetry ? 0 : null;
  reasoningSample.retry_budget_remaining = requestTracking?.guardRetryRemaining ?? 0;
  reasoningSample.upstream_http_status = upstreamStatus;
  if (transportFailure) {
    recordFailedProxyRequestForSample(monitor, requestTracking, reasoningSample);
  } else {
    recordInspectedResponseForSample(
      monitor,
      reasoningSample,
      null,
      false,
      reasoningSample.is_streaming ? "stream" : "non-stream",
    );
    setRequestTrackingOutcome(requestTracking, "inspected");
  }
  if (!modelInsightsAlreadyFinalized) {
    finalizeModelInsights(monitor, pathname, modelContext, errorPayload);
  }
  if (!blockedResponseAlreadyRecorded) {
    recordBlockedResponse(
      monitor,
      reasoningSample.is_streaming ? "stream" : "non-stream",
      "timeout",
    );
  }

  const failureSummary = buildFailureSummary(
    new Error(phase === "first_progress" ? "upstream first progress timeout" : "upstream total timeout"),
  );
  if (forwardingStarted) {
    recordTimeoutOutcome(monitor, phase, "disconnect_after_forward");
    reasoningSample.timeout_response_control_lost = true;
    completeReasoningBehaviorSample({
      runtime,
      sample: reasoningSample,
      structure: structureAccumulator,
      modelContext,
      finalAction: "timeout_disconnected_after_forward",
      clientHttpStatus: null,
      matchedCurrentRule: Boolean(reasoningSample.matched_current_rule),
      blockedByGateway: true,
      failureSummary,
    });
    res.destroy();
    return { handled: true };
  }

  if (canRetry) {
    return { timeoutRetry: true, failureSummary };
  }

  const reasonHeader = phase === "first_progress"
    ? "upstream-first-progress-timeout"
    : "upstream-total-timeout";
  const body = buildLatencyTimeoutErrorBody(phase, limitMs, requestTracking);
  recordTimeoutOutcome(monitor, phase, "return_502");
  for (const headerName of res.getHeaderNames()) {
    res.removeHeader(headerName);
  }
  res.writeHead(502, {
    "content-type": "application/json; charset=utf-8",
    "x-codex-retry-gateway-reason": reasonHeader,
  });
  markReasoningSampleClientHeadersSent(reasoningSample);
  markReasoningSampleClientWrite(reasoningSample);
  res.end(body);
  completeReasoningBehaviorSample({
    runtime,
    sample: reasoningSample,
    structure: structureAccumulator,
    modelContext,
    finalAction: phase === "first_progress" ? "first_progress_timeout_returned_502" : "total_timeout_returned_502",
    clientHttpStatus: 502,
    matchedCurrentRule: Boolean(reasoningSample.matched_current_rule),
    blockedByGateway: true,
    failureSummary,
  });
  return { handled: true };
}

function buildReasoningBehaviorAttemptSample(runtime, requestTracking, attemptIndex, requestIsStream) {
  const startedAtMs = Date.now();
  const requestModel =
    normalizeNonEmptyString(requestTracking?.requested_model) ||
    normalizeNonEmptyString(requestTracking?.requestJson?.model);
  const localConfigModel = normalizeNonEmptyString(requestTracking?.localConfigModel);
  const effectiveLocalModel = requestModel || localConfigModel;
  return {
    sample_id: nextReasoningSampleId(runtime.reasoningBehavior),
    gateway_request_id: requestTracking.gateway_request_id,
    request_id: requestTracking.gateway_request_id,
    attempt_id: `${requestTracking.gateway_request_id}:attempt:${attemptIndex + 1}`,
    ts: new Date(startedAtMs).toISOString(),
    date_key: toLocalDateKey(startedAtMs),
    path: requestTracking.pathname,
    method: requestTracking.method,
    is_streaming: Boolean(requestIsStream),
    session_id: normalizeCodexTurnIdentifier(requestTracking?.session_id),
    turn_id: normalizeCodexTurnIdentifier(requestTracking?.turn_id),
    request_kind: requestTracking.request_kind || REQUEST_KIND_NORMAL,
    intercept_exempt_reason: requestTracking.intercept_exempt_reason || null,
    request_model: requestModel,
    request_model_family: normalizeModelFamily(requestModel),
    local_config_model: localConfigModel,
    effective_local_model: effectiveLocalModel,
    effective_local_model_family: normalizeModelFamily(effectiveLocalModel),
    request_reasoning_effort:
      normalizeReasoningEffort(requestTracking?.requestJson?.reasoning?.effort) ||
      requestTracking?.active_probe_reasoning_effort ||
      null,
    request_summary: requestTracking.request_summary || null,
    request_payload_excerpt: requestTracking.request_payload_excerpt || null,
    request_started_at: new Date(startedAtMs).toISOString(),
    request_started_at_ms: startedAtMs,
    upstream_fetch_started_at: null,
    upstream_fetch_started_at_ms: null,
    upstream_headers_at: null,
    upstream_headers_at_ms: null,
    first_stream_chunk_at: null,
    first_stream_chunk_at_ms: null,
    first_content_at: null,
    first_content_at_ms: null,
    first_progress_at: null,
    first_progress_at_ms: null,
    final_chunk_at: null,
    final_chunk_at_ms: null,
    request_finished_at: null,
    request_finished_at_ms: null,
    duration_total_ms: null,
    upstream_wait_ms: null,
    time_to_first_chunk_ms: null,
    time_to_first_content_ms: null,
    time_to_first_progress_ms: null,
    stream_duration_ms: null,
    client_headers_sent_at: null,
    client_headers_sent_at_ms: null,
    client_first_write_at: null,
    client_first_write_at_ms: null,
    time_to_client_first_write_ms: null,
    response_forwarding_started: false,
    policy_trigger: null,
    policy_action: null,
    retry_trigger: null,
    retry_delay_ms: null,
    retry_after_raw: null,
    retry_after_ms: null,
    retry_budget_used: attemptIndex,
    retry_budget_remaining: null,
    timeout_phase: null,
    timeout_limit_ms: null,
    timeout_response_control_lost: false,
    input_tokens: null,
    cached_input_tokens: null,
    cache_creation_input_tokens: null,
    reasoning_tokens: null,
    output_tokens: null,
    total_tokens: null,
    output_tps: null,
    visible_output_tps: null,
    total_observed_tps: null,
    reasoning_adjusted_tps: null,
    time_normalization_deviation: null,
    has_commentary: false,
    has_final_answer: false,
    final_answer_only: false,
    has_tool_call: false,
    has_reasoning_item: false,
    has_output_text: false,
    event_type_counts: {},
    response_item_type_counts: {},
    matched_current_rule: false,
    blocked_by_gateway: false,
    upstream_stream_terminated: false,
    internal_retry_attempt_index: attemptIndex,
    internal_retry_remaining: null,
    final_action: "pending",
    upstream_http_status: null,
    client_http_status: null,
    upstream_model: null,
    stream_model: null,
    final_response_model: null,
    provider_id: null,
    account_id: null,
    route_id: null,
    provider_rule_id: null,
    provider_rule_mode: null,
    provider_rule_tier: "default",
    config_revision: null,
    requested_model: requestModel,
    routed_model: null,
    observed_model: null,
    observed_models: [],
    selection_mode: null,
    selection_reason: null,
    switch_index: null,
    health_before: null,
    health_after: null,
    half_open_probe: null,
    lease_acquired_at_ms: null,
    lease_released_at_ms: null,
    delivery_committed: false,
    system_fingerprint: null,
    service_tier: null,
    failure_summary: null,
    upstream_error_content: null,
    evidence_log_seq_range: null,
  };
}

function applyModelContextToReasoningSample(sample, modelContext) {
  sample.upstream_model = modelContext?.upstreamModel || sample.upstream_model;
  sample.stream_model = modelContext?.streamModel || sample.stream_model;
  sample.final_response_model = modelContext?.finalResponseModel || sample.final_response_model;
  const observedModels = modelContext?.observedModels instanceof Set
    ? [...modelContext.observedModels]
    : [];
  sample.observed_models = observedModels;
  sample.observed_model = modelContext?.lastObservedModel || observedModels.at(-1) || null;
  sample.system_fingerprint = modelContext?.systemFingerprint || sample.system_fingerprint;
  sample.service_tier = modelContext?.serviceTier || sample.service_tier;
}

function applyParsedUsageToReasoningSample(sample, parsed) {
  const inputTokens = extractInputTokens(parsed);
  const cachedInputTokens = extractCachedInputTokens(parsed);
  const cacheCreationInputTokens = extractCacheCreationInputTokens(parsed);
  const reasoningTokens = extractReasoningTokens(parsed);
  const outputTokens = extractOutputTokens(parsed);
  const totalTokens = extractTotalTokens(parsed);
  if (Number.isInteger(inputTokens)) {
    sample.input_tokens = inputTokens;
  }
  if (Number.isInteger(cachedInputTokens)) {
    sample.cached_input_tokens = cachedInputTokens;
  }
  if (Number.isInteger(cacheCreationInputTokens)) {
    sample.cache_creation_input_tokens = cacheCreationInputTokens;
  }
  if (Number.isInteger(reasoningTokens)) {
    sample.reasoning_tokens = reasoningTokens;
  }
  if (Number.isInteger(outputTokens)) {
    sample.output_tokens = outputTokens;
  }
  if (Number.isInteger(totalTokens)) {
    sample.total_tokens = totalTokens;
  } else {
    const computedTotal =
      Number(sample.input_tokens || 0) +
      Number(sample.output_tokens || 0);
    sample.total_tokens = computedTotal > 0 ? computedTotal : null;
  }
  sample.system_fingerprint =
    extractPayloadSystemFingerprint(parsed) || sample.system_fingerprint;
  sample.service_tier = extractPayloadServiceTier(parsed) || sample.service_tier;
}

function finalizeReasoningBehaviorSample(sample, structure, overrides = {}) {
  finalizeStructureSignals(sample, structure);
  const finishedAtMs = Number.isFinite(overrides.request_finished_at_ms)
    ? overrides.request_finished_at_ms
    : Date.now();
  sample.request_finished_at_ms = finishedAtMs;
  sample.request_finished_at = new Date(finishedAtMs).toISOString();
  if (Number.isFinite(sample.request_started_at_ms)) {
    sample.duration_total_ms = Math.max(0, finishedAtMs - sample.request_started_at_ms);
  }
  if (
    Number.isFinite(sample.upstream_fetch_started_at_ms) &&
    Number.isFinite(sample.upstream_headers_at_ms)
  ) {
    sample.upstream_wait_ms = Math.max(
      0,
      sample.upstream_headers_at_ms - sample.upstream_fetch_started_at_ms,
    );
  }
  if (
    Number.isFinite(sample.upstream_fetch_started_at_ms) &&
    Number.isFinite(sample.first_stream_chunk_at_ms)
  ) {
    sample.time_to_first_chunk_ms = Math.max(
      0,
      sample.first_stream_chunk_at_ms - sample.upstream_fetch_started_at_ms,
    );
  }
  if (
    Number.isFinite(sample.upstream_fetch_started_at_ms) &&
    Number.isFinite(sample.first_content_at_ms)
  ) {
    sample.time_to_first_content_ms = Math.max(
      0,
      sample.first_content_at_ms - sample.upstream_fetch_started_at_ms,
    );
  }
  if (
    Number.isFinite(sample.upstream_fetch_started_at_ms) &&
    Number.isFinite(sample.first_progress_at_ms)
  ) {
    sample.time_to_first_progress_ms = Math.max(
      0,
      sample.first_progress_at_ms - sample.upstream_fetch_started_at_ms,
    );
  }
  if (
    Number.isFinite(sample.upstream_fetch_started_at_ms) &&
    Number.isFinite(sample.client_first_write_at_ms)
  ) {
    sample.time_to_client_first_write_ms = Math.max(
      0,
      sample.client_first_write_at_ms - sample.upstream_fetch_started_at_ms,
    );
  }
  if (
    Number.isFinite(sample.first_stream_chunk_at_ms) &&
    Number.isFinite(sample.final_chunk_at_ms)
  ) {
    sample.stream_duration_ms = Math.max(
      0,
      sample.final_chunk_at_ms - sample.first_stream_chunk_at_ms,
    );
  }
  const outputTokens = Number(sample.output_tokens || 0);
  const reasoningTokens = Number(sample.reasoning_tokens || 0);
  const observedTokens = Number(sample.total_tokens || 0) || reasoningTokens + outputTokens;
  if (Number.isFinite(sample.duration_total_ms) && sample.duration_total_ms > 0) {
    sample.output_tps = roundMetric((outputTokens * 1000) / sample.duration_total_ms, 4);
    sample.total_observed_tps = roundMetric(
      (observedTokens * 1000) / sample.duration_total_ms,
      4,
    );
  }
  if (Number.isFinite(sample.stream_duration_ms) && sample.stream_duration_ms > 0) {
    sample.visible_output_tps = roundMetric(
      (outputTokens * 1000) / sample.stream_duration_ms,
      4,
    );
  }
  if (
    Number.isFinite(sample.request_finished_at_ms) &&
    Number.isFinite(sample.upstream_headers_at_ms)
  ) {
    const adjustedDurationMs = sample.request_finished_at_ms - sample.upstream_headers_at_ms;
    if (adjustedDurationMs >= 250) {
      sample.reasoning_adjusted_tps = roundMetric(
        ((reasoningTokens + outputTokens) * 1000) / adjustedDurationMs,
        4,
      );
    }
  }
  if (
    Number.isFinite(sample.duration_total_ms) &&
    sample.duration_total_ms > 0 &&
    observedTokens > 0
  ) {
    const msPerToken = sample.duration_total_ms / observedTokens;
    const baselineMsPerToken = 35;
    sample.time_normalization_deviation = roundMetric(
      Math.max(0, (baselineMsPerToken - msPerToken) / baselineMsPerToken),
      4,
    );
  }
  sample.internal_retry_remaining =
    overrides.internal_retry_remaining ?? sample.internal_retry_remaining;
  sample.retry_budget_remaining =
    overrides.retry_budget_remaining ??
    sample.retry_budget_remaining ??
    sample.internal_retry_remaining;
  sample.matched_current_rule =
    overrides.matched_current_rule ?? sample.matched_current_rule;
  sample.blocked_by_gateway =
    overrides.blocked_by_gateway ?? sample.blocked_by_gateway;
  sample.final_action = overrides.final_action || sample.final_action;
  sample.client_http_status =
    overrides.client_http_status === undefined
      ? sample.client_http_status
      : overrides.client_http_status;
  sample.upstream_http_status =
    overrides.upstream_http_status === undefined
      ? sample.upstream_http_status
      : overrides.upstream_http_status;
  sample.failure_summary = overrides.failure_summary || sample.failure_summary;
  sample.upstream_error_content =
    overrides.upstream_error_content || sample.upstream_error_content;
  sample.evidence_log_seq_range = overrides.evidence_log_seq_range || {
    from: sample.evidence_log_seq_range?.from ?? null,
    to: overrides.latest_log_seq ?? null,
  };
  return sample;
}

function clonePlainSample(sample) {
  const commentaryObserved = Boolean(sample.commentary_observed ?? sample.has_commentary);
  return {
    policy_trigger: null,
    policy_action: null,
    retry_trigger: null,
    retry_delay_ms: null,
    retry_after_raw: null,
    retry_after_ms: null,
    retry_budget_used: null,
    retry_budget_remaining: null,
    first_progress_at: null,
    first_progress_at_ms: null,
    time_to_first_progress_ms: null,
    client_headers_sent_at: null,
    client_headers_sent_at_ms: null,
    client_first_write_at: null,
    client_first_write_at_ms: null,
    time_to_client_first_write_ms: null,
    timeout_phase: null,
    timeout_limit_ms: null,
    timeout_response_control_lost: null,
    response_forwarding_started: null,
    ...sample,
    commentary_observed: commentaryObserved,
    commentary_not_observed: !commentaryObserved,
    request_summary: sample.request_summary
      ? {
          ...sample.request_summary,
          sanitized_headers: {
            ...(sample.request_summary.sanitized_headers || {}),
          },
        }
      : null,
    request_payload_excerpt:
      sample.request_payload_excerpt === null || sample.request_payload_excerpt === undefined
        ? sample.request_payload_excerpt
        : redactEncryptedContentText(sample.request_payload_excerpt),
    failure_summary: sample.failure_summary ? { ...sample.failure_summary } : null,
    // 上游错误正文只允许进入独立拦截错误 store，不进入 analytics 日文件或近期样本。
    upstream_error_content: null,
    event_type_counts: { ...(sample.event_type_counts || {}) },
    response_item_type_counts: { ...(sample.response_item_type_counts || {}) },
    evidence_log_seq_range: sample.evidence_log_seq_range
      ? { ...sample.evidence_log_seq_range }
      : null,
  };
}

function mergeSamplesById(samples) {
  const merged = new Map();
  for (const sample of samples) {
    if (!sample || !sample.sample_id) {
      continue;
    }
    merged.set(sample.sample_id, clonePlainSample(sample));
  }
  return [...merged.values()].sort((left, right) =>
    `${left.ts || ""}`.localeCompare(`${right.ts || ""}`),
  );
}

function topReasoningTokensForSamples(samples, limit = 5) {
  const counts = new Map();
  for (const sample of samples) {
    if (!Number.isInteger(sample?.reasoning_tokens)) {
      continue;
    }
    const value = sample.reasoning_tokens;
    counts.set(value, (counts.get(value) || 0) + 1);
  }
  const total = samples.length || 1;
  return [...counts.entries()]
    .sort((left, right) => {
      if (right[1] !== left[1]) {
        return right[1] - left[1];
      }
      return left[0] - right[0];
    })
    .slice(0, limit)
    .map(([value, count]) => ({
      value,
      count,
      ratio: roundMetric(count / total, 6),
    }));
}

function repeatedReasoningTokensForSamples(samples, limit = 3) {
  return topReasoningTokensForSamples(samples, samples.length)
    .filter((entry) => entry.count > 1)
    .slice(0, limit);
}

function buildOutputTpsBuckets(samples) {
  const buckets = [
    { label: "0-5", min: 0, max: 5, count: 0 },
    { label: "5-15", min: 5, max: 15, count: 0 },
    { label: "15-30", min: 15, max: 30, count: 0 },
    { label: "30+", min: 30, max: Number.POSITIVE_INFINITY, count: 0 },
  ];
  for (const sample of samples) {
    const value = Number(sample?.output_tps);
    if (!Number.isFinite(value)) {
      continue;
    }
    const bucket = buckets.find((item) => value >= item.min && value < item.max);
    if (bucket) {
      bucket.count += 1;
    }
  }
  return buckets.map(({ label, count }) => ({ label, count }));
}

function summarizeCandidatePatternStatus(samples) {
  const entries = Array.isArray(samples) ? samples : [];
  if (entries.some((sample) => sample?.blocked_by_gateway)) {
    return "blocked";
  }
  if (entries.some((sample) => sample?.matched_current_rule)) {
    return "matched_current_rule";
  }
  if (
    entries.length > 0 &&
    entries.every(
      (sample) =>
        sample?.intercept_exempt_reason === REQUEST_KIND_CONTEXT_COMPACTION,
    )
  ) {
    return "context_compaction_exempt";
  }
  return "observe_only";
}

function summarizeGroupedSamples(groupEntries, totalCount) {
  const entries = [...groupEntries.entries()].map(([key, samples]) => {
    const count = samples.length;
    return {
      key,
      count,
      ratio: totalCount === 0 ? 0 : count / totalCount,
      final_answer_only_ratio:
        count === 0
          ? 0
          : samples.filter((sample) => sample.final_answer_only).length / count,
      commentary_present_ratio:
        count === 0
          ? 0
          : samples.filter((sample) => sample.has_commentary).length / count,
      commentary_observed_ratio:
        count === 0
          ? 0
          : samples.filter((sample) => sample.has_commentary).length / count,
      avg_duration_total_ms: roundMetric(
        averageMetric(samples, (sample) => sample.duration_total_ms) ?? 0,
        2,
      ),
      avg_output_tps: roundMetric(
        averageMetric(samples, (sample) => sample.output_tps) ?? 0,
        4,
      ),
      avg_reasoning_adjusted_tps: roundMetric(
        averageMetric(samples, (sample) => sample.reasoning_adjusted_tps) ?? 0,
        4,
      ),
      top_reasoning_tokens: repeatedReasoningTokensForSamples(samples, 3).map((entry) => ({
        value: entry.value,
        count: entry.count,
      })),
    };
  });
  return entries.sort((left, right) => {
    if (right.count !== left.count) {
      return right.count - left.count;
    }
    return `${left.key}`.localeCompare(`${right.key}`);
  });
}

function buildReasoningBehaviorSnapshotFromSamples(samples, options = {}) {
  const recentLimit = Number.isInteger(options.recent_limit) ? options.recent_limit : 50;
  const sortedSamples = [...(Array.isArray(samples) ? samples : [])].sort((left, right) =>
    `${right.ts || ""}`.localeCompare(`${left.ts || ""}`),
  );
  const totalSamples = sortedSamples.length;
  const finalAnswerOnlyCount = sortedSamples.filter((sample) => sample.final_answer_only).length;
  const commentaryPresentCount = sortedSamples.filter((sample) => sample.has_commentary).length;
  const byModelFamilyGroups = new Map();
  const byReasoningEffortGroups = new Map();
  const byFamilyEffortGroups = new Map();
  const byReasoningTokenGroups = new Map();
  const candidatePatternGroups = new Map();

  for (const sample of sortedSamples) {
    const modelFamily =
      sample.effective_local_model_family ||
      sample.request_model_family ||
      normalizeModelFamily(sample.request_model || sample.upstream_model || sample.final_response_model);
    const reasoningEffort = sample.request_reasoning_effort || "unknown";
    if (!byModelFamilyGroups.has(modelFamily)) {
      byModelFamilyGroups.set(modelFamily, []);
    }
    byModelFamilyGroups.get(modelFamily).push(sample);

    if (!byReasoningEffortGroups.has(reasoningEffort)) {
      byReasoningEffortGroups.set(reasoningEffort, []);
    }
    byReasoningEffortGroups.get(reasoningEffort).push(sample);

    const familyEffortKey = `${modelFamily}|${reasoningEffort}`;
    if (!byFamilyEffortGroups.has(familyEffortKey)) {
      byFamilyEffortGroups.set(familyEffortKey, []);
    }
    byFamilyEffortGroups.get(familyEffortKey).push(sample);

    if (Number.isInteger(sample.reasoning_tokens)) {
      const reasoningKey = String(sample.reasoning_tokens);
      if (!byReasoningTokenGroups.has(reasoningKey)) {
        byReasoningTokenGroups.set(reasoningKey, []);
      }
      byReasoningTokenGroups.get(reasoningKey).push(sample);

      if (
        sample.final_answer_only &&
        !sample.has_commentary &&
        Number(sample.time_normalization_deviation || 0) >= 0
      ) {
        const patternKey = `reasoning=${sample.reasoning_tokens}|final_answer_only|commentary_not_observed`;
        if (!candidatePatternGroups.has(patternKey)) {
          candidatePatternGroups.set(patternKey, []);
        }
        candidatePatternGroups.get(patternKey).push(sample);
      }
    }
  }

  const byModelFamily = summarizeGroupedSamples(byModelFamilyGroups, totalSamples).map((entry) => ({
    model_family: entry.key,
    count: entry.count,
    ratio: roundMetric(entry.ratio, 6),
    final_answer_only_ratio: roundMetric(entry.final_answer_only_ratio, 6),
    commentary_present_ratio: roundMetric(entry.commentary_present_ratio, 6),
    commentary_observed_ratio: roundMetric(entry.commentary_observed_ratio, 6),
    avg_duration_total_ms: entry.avg_duration_total_ms,
    avg_output_tps: entry.avg_output_tps,
    top_reasoning_tokens: entry.top_reasoning_tokens,
  }));

  const byReasoningEffort = summarizeGroupedSamples(byReasoningEffortGroups, totalSamples).map((entry) => ({
    reasoning_effort: entry.key,
    count: entry.count,
    ratio: roundMetric(entry.ratio, 6),
    final_answer_only_ratio: roundMetric(entry.final_answer_only_ratio, 6),
    commentary_present_ratio: roundMetric(entry.commentary_present_ratio, 6),
    commentary_observed_ratio: roundMetric(entry.commentary_observed_ratio, 6),
    avg_duration_total_ms: entry.avg_duration_total_ms,
    avg_reasoning_adjusted_tps: entry.avg_reasoning_adjusted_tps,
    top_reasoning_tokens: entry.top_reasoning_tokens,
  }));

  const byModelFamilyAndEffort = summarizeGroupedSamples(
    byFamilyEffortGroups,
    totalSamples,
  ).map((entry) => {
    const [modelFamily, reasoningEffort] = `${entry.key}`.split("|");
    return {
      group_key: entry.key,
      group_label: `${modelFamily} / ${reasoningEffort}`,
      model_family: modelFamily,
      reasoning_effort: reasoningEffort,
      count: entry.count,
      ratio: roundMetric(entry.ratio, 6),
      final_answer_only_ratio: roundMetric(entry.final_answer_only_ratio, 6),
      commentary_present_ratio: roundMetric(entry.commentary_present_ratio, 6),
      commentary_observed_ratio: roundMetric(entry.commentary_observed_ratio, 6),
      avg_duration_total_ms: entry.avg_duration_total_ms,
      avg_output_tps: entry.avg_output_tps,
      top_reasoning_tokens: entry.top_reasoning_tokens,
    };
  });

  const byReasoningToken = [...byReasoningTokenGroups.entries()]
    .map(([value, tokenSamples]) => ({
      value: Number.parseInt(value, 10),
      count: tokenSamples.length,
      final_answer_only_ratio: roundMetric(
        tokenSamples.filter((sample) => sample.final_answer_only).length / tokenSamples.length,
        6,
      ),
      commentary_present_ratio: roundMetric(
        tokenSamples.filter((sample) => sample.has_commentary).length / tokenSamples.length,
        6,
      ),
      commentary_observed_ratio: roundMetric(
        tokenSamples.filter((sample) => sample.has_commentary).length / tokenSamples.length,
        6,
      ),
      avg_duration_total_ms: roundMetric(
        averageMetric(tokenSamples, (sample) => sample.duration_total_ms) ?? 0,
        2,
      ),
      avg_output_tps: roundMetric(
        averageMetric(tokenSamples, (sample) => sample.output_tps) ?? 0,
        4,
      ),
      avg_time_normalization_deviation: roundMetric(
        averageMetric(tokenSamples, (sample) => sample.time_normalization_deviation) ?? 0,
        4,
      ),
      last_seen_at: tokenSamples
        .map((sample) => sample.ts)
        .sort()
        .slice(-1)[0] || null,
    }))
    .sort((left, right) => {
      if (right.count !== left.count) {
        return right.count - left.count;
      }
      return left.value - right.value;
    });

  const candidatePatterns = [...candidatePatternGroups.entries()]
    .map(([patternKey, patternSamples]) => ({
      pattern_key: patternKey,
      count: patternSamples.length,
      ratio: roundMetric(patternSamples.length / totalSamples, 6),
      avg_duration_total_ms: roundMetric(
        averageMetric(patternSamples, (sample) => sample.duration_total_ms) ?? 0,
        2,
      ),
      avg_output_tps: roundMetric(
        averageMetric(patternSamples, (sample) => sample.output_tps) ?? 0,
        4,
      ),
      avg_time_normalization_deviation: roundMetric(
        averageMetric(patternSamples, (sample) => sample.time_normalization_deviation) ?? 0,
        4,
      ),
      last_seen_at: patternSamples
        .map((sample) => sample.ts)
        .sort()
        .slice(-1)[0] || null,
      status: summarizeCandidatePatternStatus(patternSamples),
    }))
    .sort((left, right) => {
      if (right.count !== left.count) {
        return right.count - left.count;
      }
      return `${left.pattern_key}`.localeCompare(`${right.pattern_key}`);
    });

  return {
    schema_version: REASONING_BEHAVIOR_SCHEMA_VERSION,
    analytics_ready: true,
    summary: {
      total_samples: totalSamples,
      final_answer_only_ratio:
        totalSamples === 0 ? 0 : roundMetric(finalAnswerOnlyCount / totalSamples, 6),
      commentary_present_ratio:
        totalSamples === 0 ? 0 : roundMetric(commentaryPresentCount / totalSamples, 6),
      commentary_observed_ratio:
        totalSamples === 0 ? 0 : roundMetric(commentaryPresentCount / totalSamples, 6),
      avg_duration_total_ms: roundMetric(
        averageMetric(sortedSamples, (sample) => sample.duration_total_ms) ?? 0,
        2,
      ),
      avg_output_tps: roundMetric(
        averageMetric(sortedSamples, (sample) => sample.output_tps) ?? 0,
        4,
      ),
      avg_reasoning_adjusted_tps: roundMetric(
        averageMetric(sortedSamples, (sample) => sample.reasoning_adjusted_tps) ?? 0,
        4,
      ),
      wording:
        "统计结果只表示可观测结构信号，用于发现候选异常特征，不代表最终归因，也不证明模型内部没有思考。final answer only / commentary observed 不是互补关系，剩余样本可能是 tool call、reasoning item 或普通 output 组合。",
    },
    top_reasoning_tokens: topReasoningTokensForSamples(sortedSamples, 8),
    output_tps_buckets: buildOutputTpsBuckets(sortedSamples),
    by_model_family: byModelFamily,
    by_reasoning_effort: byReasoningEffort,
    by_model_family_and_effort: byModelFamilyAndEffort,
    by_reasoning_token: byReasoningToken,
    candidate_patterns: candidatePatterns,
    recent_samples: sortedSamples.slice(0, recentLimit).map(clonePlainSample),
  };
}

function buildReasoningBehaviorMetadata(runtime) {
  return {
    schema_version: REASONING_BEHAVIOR_SCHEMA_VERSION,
    analytics_ready: true,
    analytics_started_at: runtime?.reasoningBehavior?.started_at || null,
    analytics_state_root: runtime?.paths?.analyticsRoot || null,
    analytics_last_flush_at: runtime?.reasoningBehavior?.last_flush_at || null,
    analytics_last_flush_error: runtime?.reasoningBehavior?.last_flush_error || null,
    analytics_persistence_mode: runtime?.config?.observability?.persistence_mode || "lightweight",
    analytics_buffered_bytes: runtime?.reasoningBehavior?.buffered_bytes_total || 0,
    analytics_dropped_samples: runtime?.reasoningBehavior?.dropped_sample_count || 0,
  };
}

function countInclusiveDateRangeDays(dateFrom, dateTo) {
  const normalizedFrom = normalizeDateKeyInput(dateFrom);
  const normalizedTo = normalizeDateKeyInput(dateTo);
  if (!normalizedFrom || !normalizedTo) {
    return null;
  }
  const fromMs = Date.parse(`${normalizedFrom}T00:00:00.000Z`);
  const toMs = Date.parse(`${normalizedTo}T00:00:00.000Z`);
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs < fromMs) {
    return null;
  }
  return Math.floor((toMs - fromMs) / 86400000) + 1;
}

function buildReasoningRangeDegradePayload(runtime, dateFrom, dateTo, maxDays) {
  return {
    ok: true,
    ...buildReasoningBehaviorMetadata(runtime),
    date_from: dateFrom,
    date_to: dateTo,
    degraded: true,
    degrade_reason: "date_range_too_large",
    max_inline_range_days: maxDays,
    message: "时间段过大，已跳过明细读取；请缩小时间段或使用分片/压缩包导出。",
    summary: {
      total_samples: 0,
      wording: "统计结果用于发现候选复盘特征，不代表最终归因。",
    },
    top_reasoning_tokens: [],
    output_tps_buckets: [],
    by_model_family: [],
    by_reasoning_effort: [],
    by_model_family_and_effort: [],
    by_reasoning_token: [],
    candidate_patterns: [],
    recent_samples: [],
  };
}

function addDaysToDateKey(dateKey, days) {
  const date = new Date(`${dateKey}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function listInclusiveDateKeys(dateFrom, dateTo) {
  const totalDays = countInclusiveDateRangeDays(dateFrom, dateTo);
  if (!Number.isInteger(totalDays) || totalDays <= 0) {
    return [];
  }
  const dates = [];
  for (let index = 0; index < totalDays; index += 1) {
    dates.push(addDaysToDateKey(dateFrom, index));
  }
  return dates;
}

function buildReasoningExportJobPublic(job) {
  if (!job) {
    return null;
  }
  return {
    job_id: job.job_id,
    status: job.status,
    format: job.format,
    date_from: job.date_from,
    date_to: job.date_to,
    created_at: job.created_at,
    started_at: job.started_at,
    finished_at: job.finished_at,
    error_message: job.error_message,
    output_path: job.output_path,
    download_url:
      job.status === "completed"
        ? `${REASONING_BEHAVIOR_EXPORT_API_PATH}/jobs/${encodeURIComponent(job.job_id)}/download`
        : null,
    progress: {
      total_days: job.total_days,
      processed_days: job.processed_days,
      sample_count: job.sample_count,
      percent:
        job.total_days > 0
          ? roundMetric(Math.min(1, job.processed_days / job.total_days), 4)
          : 0,
    },
  };
}

function nextReasoningExportJobId(state) {
  const sequence = state.next_export_job_sequence;
  state.next_export_job_sequence += 1;
  return `reasoning_export_${Date.now()}_${sequence}`;
}

function trimReasoningExportJobs(state) {
  const jobs = [...state.export_jobs.values()].sort((left, right) =>
    `${right.created_at || ""}`.localeCompare(`${left.created_at || ""}`),
  );
  for (const job of jobs.slice(REASONING_BEHAVIOR_EXPORT_JOB_LIMIT)) {
    if (job.status === "running" || job.status === "queued") {
      continue;
    }
    state.export_jobs.delete(job.job_id);
  }
}

async function writeReasoningExportJobFile(runtime, job, samples) {
  const exportRoot = path.join(runtime.paths.analyticsRoot, "exports", job.job_id);
  await mkdir(exportRoot, { recursive: true });
  const extension = job.format === "csv" ? "csv" : "json";
  const outputPath = path.join(exportRoot, `reasoning-export.${extension}`);
  if (job.format === "csv") {
    await writeFile(outputPath, buildReasoningBehaviorCsv(samples), "utf8");
  } else {
    const snapshot = buildReasoningBehaviorSnapshotFromSamples(samples, {
      recent_limit: Math.min(samples.length, 200),
    });
    const payload = {
      ok: true,
      exported_at: new Date().toISOString(),
      ...buildReasoningBehaviorMetadata(runtime),
      date_from: job.date_from,
      date_to: job.date_to,
      schema_version: REASONING_BEHAVIOR_SCHEMA_VERSION,
      background_export: true,
      export_job_id: job.job_id,
      ...snapshot,
      samples,
    };
    await writeFile(outputPath, `${JSON.stringify(payload, null, 2)}\n`, "utf8");
  }
  return outputPath;
}

async function readReasoningBehaviorSamplesByDateKey(runtime, dateKey) {
  const combinedSamples = [];
  const fileSamples = await readReasoningBehaviorDayFile(runtime, dateKey);
  combinedSamples.push(...fileSamples);
  const cachedSamples = runtime.reasoningBehavior.daily_cache.get(dateKey) || [];
  combinedSamples.push(...cachedSamples);
  const inflightSamples = runtime.reasoningBehavior.daily_inflight_batches.get(dateKey)?.samples || [];
  combinedSamples.push(...inflightSamples);
  const bufferedSamples = runtime.reasoningBehavior.daily_buffers.get(dateKey) || [];
  combinedSamples.push(...bufferedSamples);
  return mergeSamplesById(combinedSamples);
}

async function runReasoningExportJob(runtime, job) {
  job.status = "running";
  job.started_at = new Date().toISOString();
  const samples = [];
  try {
    for (const dateKey of job.date_keys) {
      const daySamples = await readReasoningBehaviorSamplesByDateKey(runtime, dateKey);
      samples.push(...daySamples);
      job.processed_days += 1;
      job.sample_count = samples.length;
      await new Promise((resolve) => setImmediate(resolve));
    }
    const mergedSamples = mergeSamplesById(samples).sort((left, right) =>
      `${right.ts || ""}`.localeCompare(`${left.ts || ""}`),
    );
    job.sample_count = mergedSamples.length;
    job.output_path = await writeReasoningExportJobFile(runtime, job, mergedSamples);
    job.status = "completed";
    job.finished_at = new Date().toISOString();
  } catch (error) {
    job.status = "failed";
    job.error_message = `${error?.message || error}`;
    job.finished_at = new Date().toISOString();
    runtime.logger(
      `[analytics-error] reasoning background export failed job=${job.job_id} message=${job.error_message}`,
    );
  }
}

function startReasoningExportJob(runtime, { format, dateFrom, dateTo }) {
  const dateKeys = listInclusiveDateKeys(dateFrom, dateTo);
  const job = {
    job_id: nextReasoningExportJobId(runtime.reasoningBehavior),
    status: "queued",
    format: format === "csv" ? "csv" : "json",
    date_from: dateFrom,
    date_to: dateTo,
    date_keys: dateKeys,
    total_days: dateKeys.length,
    processed_days: 0,
    sample_count: 0,
    created_at: new Date().toISOString(),
    started_at: null,
    finished_at: null,
    output_path: null,
    error_message: null,
  };
  runtime.reasoningBehavior.export_jobs.set(job.job_id, job);
  trimReasoningExportJobs(runtime.reasoningBehavior);
  setImmediate(() => {
    runReasoningExportJob(runtime, job);
  });
  return job;
}

function buildReasoningBehaviorDayFilePath(runtime, dateKey) {
  return path.join(runtime.paths.analyticsRoot, `reasoning-behavior-${dateKey}.json`);
}

function cacheReasoningBehaviorDaySamples(runtime, dateKey, samples) {
  const state = runtime.reasoningBehavior;
  const previousBytes = state.daily_cache_bytes.get(dateKey) || 0;
  state.daily_cache_bytes_total = Math.max(0, state.daily_cache_bytes_total - previousBytes);
  state.daily_cache.delete(dateKey);
  state.daily_cache_bytes.delete(dateKey);
  state.daily_loaded.delete(dateKey);

  const cacheLimit = Math.max(
    1024 * 1024,
    Number(runtime.config?.observability?.analytics?.memory_limit_bytes) || 0,
  );
  if (!Array.isArray(samples)) {
    return;
  }
  let serializedSamples;
  try {
    serializedSamples = JSON.stringify(samples);
  } catch {
    return;
  }
  if (typeof serializedSamples !== "string") {
    return;
  }
  const cacheBytes = Buffer.byteLength(serializedSamples, "utf8");
  if (cacheBytes > cacheLimit) {
    return;
  }
  state.daily_cache.set(dateKey, samples);
  state.daily_cache_bytes.set(dateKey, cacheBytes);
  state.daily_loaded.add(dateKey);
  state.daily_cache_bytes_total += cacheBytes;
  while (state.daily_cache_bytes_total > cacheLimit && state.daily_cache.size > 1) {
    const oldestDateKey = state.daily_cache.keys().next().value;
    if (!oldestDateKey || oldestDateKey === dateKey) {
      break;
    }
    const oldestBytes = state.daily_cache_bytes.get(oldestDateKey) || 0;
    state.daily_cache.delete(oldestDateKey);
    state.daily_cache_bytes.delete(oldestDateKey);
    state.daily_loaded.delete(oldestDateKey);
    state.daily_cache_bytes_total = Math.max(0, state.daily_cache_bytes_total - oldestBytes);
  }
}

function enforceReasoningBehaviorCacheMemoryLimit(runtime) {
  const state = runtime.reasoningBehavior;
  const maxBytes = Math.max(
    1024 * 1024,
    Number(runtime.config?.observability?.analytics?.memory_limit_bytes) || 0,
  );
  let evictedCount = 0;
  while (state.daily_cache_bytes_total > maxBytes && state.daily_cache.size > 0) {
    const oldestDateKey = state.daily_cache.keys().next().value;
    if (!oldestDateKey) {
      break;
    }
    const cachedBytes = state.daily_cache_bytes.get(oldestDateKey) || 0;
    state.daily_cache.delete(oldestDateKey);
    state.daily_cache_bytes.delete(oldestDateKey);
    state.daily_loaded.delete(oldestDateKey);
    state.daily_cache_bytes_total = Math.max(0, state.daily_cache_bytes_total - cachedBytes);
    evictedCount += 1;
  }
  return evictedCount;
}

async function readReasoningBehaviorDayFile(runtime, dateKey) {
  if (!shouldPersistObservability(runtime)) {
    return runtime.reasoningBehavior.daily_cache.get(dateKey) || [];
  }
  const state = runtime.reasoningBehavior;
  if (state.daily_loaded.has(dateKey)) {
    return state.daily_cache.get(dateKey) || [];
  }
  const pending = state.daily_load_promises.get(dateKey);
  if (pending) return pending;
  const loadPromise = (async () => {
    const filePath = buildReasoningBehaviorDayFilePath(runtime, dateKey);
    let rawText;
    try {
      rawText = await readFile(filePath, "utf8");
    } catch (error) {
      if (error?.code === "ENOENT") {
        rawText = null;
      } else {
        throw error;
      }
    }
    if (rawText === null) {
      cacheReasoningBehaviorDaySamples(runtime, dateKey, []);
      state.daily_load_promises.delete(dateKey);
      return [];
    }
    let payload;
    try {
      payload = JSON.parse(rawText);
    } catch (error) {
      error.code = error.code || "invalid_json";
      throw error;
    }
    if (!payload || !Array.isArray(payload.samples)) {
      const schemaError = new Error("reasoning analytics day snapshot has no samples array");
      schemaError.code = "invalid_schema";
      throw schemaError;
    }
    const samples = mergeSamplesById(payload.samples);
    cacheReasoningBehaviorDaySamples(runtime, dateKey, samples);
    state.daily_load_promises.delete(dateKey);
    return samples;
  })().catch((error) => {
    state.daily_load_promises.delete(dateKey);
    throw error;
  });
  state.daily_load_promises.set(dateKey, loadPromise);
  return loadPromise;
}

async function publishReasoningBehaviorDay(runtime, dateKey, samples) {
  await mkdir(runtime.paths.analyticsRoot, { recursive: true });
  const snapshot = buildReasoningBehaviorSnapshotFromSamples(samples, {
    recent_limit: Math.min(REASONING_BEHAVIOR_RECENT_SAMPLE_LIMIT, 50),
  });
  const payload = {
    date: dateKey,
    schema_version: REASONING_BEHAVIOR_SCHEMA_VERSION,
    generated_by: "codex-retry-gateway",
    samples,
    daily_summary: snapshot.summary,
  };
  const dayPath = buildReasoningBehaviorDayFilePath(runtime, dateKey);
  const tempPath = `${dayPath}.${process.pid}.${Date.now()}.${crypto.randomUUID()}.tmp`;
  try {
    await writeFile(tempPath, `${JSON.stringify(payload, null, 2)}\n`, "utf8");
    await rename(tempPath, dayPath);
  } finally {
    try {
      await rm(tempPath, { force: true });
    } catch {
      // 临时 analytics 文件清理失败不影响下次批量写入。
    }
  }
  runtime.reasoningBehavior.last_flush_at = new Date().toISOString();
  runtime.reasoningBehavior.last_flush_error = null;
}

function getReasoningBehaviorBufferedSamples(state, dateKey) {
  return state.daily_buffers.get(dateKey) || [];
}

function addReasoningBehaviorBufferedSamples(state, dateKey, samples, byteCount, { prepend = false } = {}) {
  if (!Array.isArray(samples) || samples.length === 0) {
    return;
  }
  const current = getReasoningBehaviorBufferedSamples(state, dateKey);
  state.daily_buffers.set(dateKey, prepend ? [...samples, ...current] : [...current, ...samples]);
  const normalizedBytes = Math.max(0, Number(byteCount) || 0);
  state.daily_buffer_bytes.set(dateKey, (state.daily_buffer_bytes.get(dateKey) || 0) + normalizedBytes);
  state.buffered_bytes_total += normalizedBytes;
}

function detachReasoningBehaviorBufferedSamples(state, dateKey) {
  const samples = getReasoningBehaviorBufferedSamples(state, dateKey);
  const byteCount = state.daily_buffer_bytes.get(dateKey) || 0;
  state.daily_buffers.delete(dateKey);
  state.daily_buffer_bytes.delete(dateKey);
  state.buffered_bytes_total = Math.max(0, state.buffered_bytes_total - byteCount);
  return { samples, byteCount };
}

function logReasoningBehaviorMemoryWarning(runtime, reason) {
  const state = runtime.reasoningBehavior;
  const nowMs = Date.now();
  if (nowMs - state.last_memory_warning_at_ms < OBSERVABILITY_WARNING_INTERVAL_MS) {
    return;
  }
  state.last_memory_warning_at_ms = nowMs;
  runtime.logger(
    `[analytics-warning] reason=${reason} buffered_bytes=${state.buffered_bytes_total} dropped_samples=${state.dropped_sample_count}`,
  );
}

function discardOldestBufferedReasoningSamples(runtime, targetBytes) {
  const state = runtime.reasoningBehavior;
  let removedCount = 0;
  while (state.buffered_bytes_total > targetBytes) {
    let oldestDateKey = null;
    let oldestSample = null;
    for (const [dateKey, samples] of state.daily_buffers.entries()) {
      const candidate = samples[0];
      if (!candidate) {
        continue;
      }
      if (!oldestSample || `${candidate.ts || ""}`.localeCompare(`${oldestSample.ts || ""}`) < 0) {
        oldestDateKey = dateKey;
        oldestSample = candidate;
      }
    }
    if (!oldestDateKey || !oldestSample) {
      break;
    }
    const samples = state.daily_buffers.get(oldestDateKey) || [];
    samples.shift();
    const sampleBytes = Buffer.byteLength(JSON.stringify(oldestSample), "utf8");
    const nextBytes = Math.max(0, (state.daily_buffer_bytes.get(oldestDateKey) || 0) - sampleBytes);
    state.buffered_bytes_total = Math.max(0, state.buffered_bytes_total - sampleBytes);
    state.dropped_sample_count += 1;
    removedCount += 1;
    if (samples.length === 0) {
      state.daily_buffers.delete(oldestDateKey);
      state.daily_buffer_bytes.delete(oldestDateKey);
    } else {
      state.daily_buffers.set(oldestDateKey, samples);
      state.daily_buffer_bytes.set(oldestDateKey, nextBytes);
    }
  }
  return removedCount;
}

function scheduleReasoningBehaviorRetry(runtime, dateKey) {
  if (!shouldPersistObservability(runtime)) {
    return;
  }
  const state = runtime.reasoningBehavior;
  if (state.flush_retry_timers.has(dateKey)) {
    return;
  }
  const previousDelay = state.flush_retry_delays.get(dateKey) || 0;
  const delayMs = Math.min(
    Math.max(
      OBSERVABILITY_RETRY_MIN_DELAY_MS,
      previousDelay > 0 ? previousDelay * 2 : OBSERVABILITY_RETRY_MIN_DELAY_MS,
    ),
    OBSERVABILITY_RETRY_MAX_DELAY_MS,
  );
  state.flush_retry_delays.set(dateKey, delayMs);
  const timer = setTimeout(() => {
    state.flush_retry_timers.delete(dateKey);
    if (runtime.shutting_down || !shouldPersistObservability(runtime)) {
      return;
    }
    enqueueReasoningBehaviorFlush(runtime, dateKey);
  }, delayMs);
  timer.unref?.();
  state.flush_retry_timers.set(dateKey, timer);
}

function enforceReasoningBehaviorAuditMemoryLimit(runtime) {
  if (!shouldPersistObservability(runtime)) {
    return;
  }
  const state = runtime.reasoningBehavior;
  const limit = runtime.config.observability.analytics.memory_limit_bytes;
  if (state.buffered_bytes_total <= limit) {
    return;
  }
  // 磁盘不可写时仍需保持有界；优先保留最新样本，丢弃最旧未提交数据并记录计数。
  discardOldestBufferedReasoningSamples(runtime, limit);
  logReasoningBehaviorMemoryWarning(runtime, "audit_memory_limit_reached");
}

async function flushReasoningBehaviorDay(runtime, dateKey) {
  const state = runtime.reasoningBehavior;
  if (!shouldPersistObservability(runtime)) return;
  const batch = detachReasoningBehaviorBufferedSamples(state, dateKey);
  // 阈值刷盘与最长等待定时器可能先后到达；空 batch 不得重写已有日文件。
  if (batch.samples.length === 0) return;
  state.daily_inflight_batches.set(dateKey, batch);
  try {
    const existingSamples = await readReasoningBehaviorDayFile(runtime, dateKey);
    const mergedSamples = mergeSamplesById([...existingSamples, ...batch.samples]);
    await publishReasoningBehaviorDay(runtime, dateKey, mergedSamples);
    cacheReasoningBehaviorDaySamples(runtime, dateKey, mergedSamples);
    state.flush_retry_delays.delete(dateKey);
  } catch (error) {
    addReasoningBehaviorBufferedSamples(state, dateKey, batch.samples, batch.byteCount, { prepend: true });
    enforceReasoningBehaviorAuditMemoryLimit(runtime);
    throw error;
  } finally {
    state.daily_inflight_batches.delete(dateKey);
  }
}

function shouldPersistObservability(runtime) {
  return runtime.config?.observability?.persistence_mode === "audit";
}

function enqueueReasoningBehaviorFlush(runtime, dateKey, { ignoreRetry = false } = {}) {
  const state = runtime.reasoningBehavior;
  if (!ignoreRetry && state.flush_retry_timers.has(dateKey)) {
    return state.daily_write_queues.get(dateKey) || Promise.resolve();
  }
  const queue = state.daily_write_queues.get(dateKey) || Promise.resolve();
  const next = queue
    .catch(() => {})
    .then(() => {
      if (!ignoreRetry && state.flush_retry_timers.has(dateKey)) {
        return undefined;
      }
      return flushReasoningBehaviorDay(runtime, dateKey);
    })
    .catch((error) => {
      state.last_flush_error = `${error?.message || error}`;
      runtime.logger(`[analytics-error] reasoning flush failed date=${dateKey} code=write`);
      if (!runtime.shutting_down && shouldPersistObservability(runtime)) {
        scheduleReasoningBehaviorRetry(runtime, dateKey);
      }
    });
  state.daily_write_queues.set(dateKey, next);
  return next;
}

function scheduleReasoningBehaviorFlush(runtime, dateKey) {
  const state = runtime.reasoningBehavior;
  const existingTimer = state.flush_timers.get(dateKey);
  if (existingTimer) {
    clearTimeout(existingTimer);
  }
  if (!shouldPersistObservability(runtime)) return;
  if (state.flush_retry_timers.has(dateKey)) {
    state.flush_timers.delete(dateKey);
    return;
  }
  const bufferedSamples = state.daily_buffers.get(dateKey) || [];
  const bufferedBytes = state.daily_buffer_bytes.get(dateKey) || 0;
  const limits = runtime.config.observability.analytics;
  if (
    bufferedSamples.length < limits.flush_sample_threshold &&
    bufferedBytes < limits.flush_byte_threshold
  ) {
    const timer = setTimeout(() => {
      state.flush_timers.delete(dateKey);
      enqueueReasoningBehaviorFlush(runtime, dateKey);
    }, limits.flush_max_delay_ms);
    timer.unref?.();
    state.flush_timers.set(dateKey, timer);
    return;
  }
  const timer = setTimeout(() => {
    runtime.reasoningBehavior.flush_timers.delete(dateKey);
    enqueueReasoningBehaviorFlush(runtime, dateKey);
  }, 0);
  timer.unref?.();
  runtime.reasoningBehavior.flush_timers.set(dateKey, timer);
}

function recordReasoningBehaviorSample(runtime, sample) {
  const upstreamErrorContent = cloneRequestLinkContentPreview(sample?.upstream_error_content);
  const normalizedSample = clonePlainSample(sample);
  syncRequestLinkFromReasoningSample(runtime.monitor, normalizedSample);
  recordInterceptErrorSample(runtime, {
    ...normalizedSample,
    upstream_error_content: upstreamErrorContent,
  });
  runtime.reasoningBehavior.recent_samples.unshift(normalizedSample);
  if (runtime.reasoningBehavior.recent_samples.length > REASONING_BEHAVIOR_RECENT_SAMPLE_LIMIT) {
    runtime.reasoningBehavior.recent_samples.length = REASONING_BEHAVIOR_RECENT_SAMPLE_LIMIT;
  }
  const dateKey = normalizedSample.date_key || toLocalDateKey(normalizedSample.ts || Date.now());
  const sampleBytes = Buffer.byteLength(JSON.stringify(normalizedSample), "utf8");
  addReasoningBehaviorBufferedSamples(runtime.reasoningBehavior, dateKey, [normalizedSample], sampleBytes);
  const limits = runtime.config.observability.analytics;
  const persistenceEnabled = shouldPersistObservability(runtime);
  const bufferedBytes = runtime.reasoningBehavior.buffered_bytes_total;
  if (bufferedBytes > limits.memory_limit_bytes) {
    if (persistenceEnabled) {
      const pendingTimer = runtime.reasoningBehavior.flush_timers.get(dateKey);
      if (pendingTimer) {
        clearTimeout(pendingTimer);
        runtime.reasoningBehavior.flush_timers.delete(dateKey);
      }
      // 正常可写时先交给串行队列；只有写失败回流内存后才在 flush catch 中裁剪。
      enqueueReasoningBehaviorFlush(runtime, dateKey);
      logReasoningBehaviorMemoryWarning(runtime, "flush_forced_by_memory_limit");
    } else {
      discardOldestBufferedReasoningSamples(runtime, limits.memory_limit_bytes);
      logReasoningBehaviorMemoryWarning(runtime, "memory_limit_reached");
    }
  }
  if (!persistenceEnabled) return;
  // 新样本本身过大时仍已触发强制刷盘，不能再留下一个最长等待定时器。
  if (bufferedBytes > limits.memory_limit_bytes) return;
  scheduleReasoningBehaviorFlush(runtime, dateKey);
}

async function readReasoningBehaviorSamplesByDateRange(runtime, dateFrom, dateTo) {
  const normalizedFrom = normalizeDateKeyInput(dateFrom);
  const normalizedTo = normalizeDateKeyInput(dateTo);
  const combinedSamples = [];

  if (shouldPersistObservability(runtime)) {
    let fileNames = [];
    try {
      fileNames = await readdir(runtime.paths.analyticsRoot);
    } catch (error) {
      if (error?.code !== "ENOENT") {
        throw error;
      }
    }
    for (const fileName of fileNames) {
      const match = fileName.match(/^reasoning-behavior-(\d{4}-\d{2}-\d{2})\.json$/);
      if (!match) continue;
      const dateKey = match[1];
      if (!isDateKeyWithinRange(dateKey, normalizedFrom, normalizedTo)) continue;
      const samples = await readReasoningBehaviorDayFile(runtime, dateKey);
      combinedSamples.push(...samples);
    }
  }

  for (const [dateKey, bufferedSamples] of runtime.reasoningBehavior.daily_buffers.entries()) {
    if (!isDateKeyWithinRange(dateKey, normalizedFrom, normalizedTo)) {
      continue;
    }
    combinedSamples.push(...bufferedSamples);
  }

  for (const [dateKey, cachedSamples] of runtime.reasoningBehavior.daily_cache.entries()) {
    if (!isDateKeyWithinRange(dateKey, normalizedFrom, normalizedTo)) {
      continue;
    }
    combinedSamples.push(...cachedSamples);
  }

  for (const [dateKey, batch] of runtime.reasoningBehavior.daily_inflight_batches.entries()) {
    if (!isDateKeyWithinRange(dateKey, normalizedFrom, normalizedTo)) {
      continue;
    }
    combinedSamples.push(...(batch?.samples || []));
  }

  return mergeSamplesById(combinedSamples).sort((left, right) =>
    `${right.ts || ""}`.localeCompare(`${left.ts || ""}`),
  );
}

function buildReasoningBehaviorCsv(samples) {
  const headers = [
    "sample_id",
    "gateway_request_id",
    "attempt_id",
    "ts",
    "path",
    "method",
    "request_kind",
    "intercept_exempt_reason",
    "request_model",
    "effective_local_model_family",
    "request_reasoning_effort",
    "reasoning_tokens",
    "output_tokens",
    "total_tokens",
    "duration_total_ms",
    "output_tps",
    "reasoning_adjusted_tps",
    "final_answer_only",
    "has_commentary",
    "commentary_observed",
    "has_final_answer",
    "has_tool_call",
    "has_reasoning_item",
    "policy_trigger",
    "policy_action",
    "retry_trigger",
    "retry_delay_ms",
    "retry_after_raw",
    "retry_after_ms",
    "retry_budget_used",
    "retry_budget_remaining",
    "time_to_first_chunk_ms",
    "time_to_first_content_ms",
    "first_progress_at",
    "first_progress_at_ms",
    "time_to_first_progress_ms",
    "client_headers_sent_at",
    "client_headers_sent_at_ms",
    "client_first_write_at",
    "client_first_write_at_ms",
    "time_to_client_first_write_ms",
    "stream_duration_ms",
    "timeout_phase",
    "timeout_limit_ms",
    "timeout_response_control_lost",
    "response_forwarding_started",
    "matched_current_rule",
    "blocked_by_gateway",
    "upstream_stream_terminated",
    "internal_retry_attempt_index",
    "internal_retry_remaining",
    "final_action",
    "upstream_http_status",
    "client_http_status",
    "body_bytes",
    "body_sha256",
    "request_payload_excerpt",
    "failure_code",
    "failure_message",
  ];
  const lines = [headers.join(",")];
  for (const sample of samples) {
    const values = [
      sample.sample_id,
      sample.gateway_request_id,
      sample.attempt_id,
      sample.ts,
      sample.path,
      sample.method,
      sample.request_kind,
      sample.intercept_exempt_reason,
      sample.request_model,
      sample.effective_local_model_family,
      sample.request_reasoning_effort,
      sample.reasoning_tokens,
      sample.output_tokens,
      sample.total_tokens,
      sample.duration_total_ms,
      sample.output_tps,
      sample.reasoning_adjusted_tps,
      sample.final_answer_only,
      sample.has_commentary,
      sample.commentary_observed ?? sample.has_commentary,
      sample.has_final_answer,
      sample.has_tool_call,
      sample.has_reasoning_item,
      sample.policy_trigger,
      sample.policy_action,
      sample.retry_trigger,
      sample.retry_delay_ms,
      sample.retry_after_raw,
      sample.retry_after_ms,
      sample.retry_budget_used,
      sample.retry_budget_remaining,
      sample.time_to_first_chunk_ms,
      sample.time_to_first_content_ms,
      sample.first_progress_at,
      sample.first_progress_at_ms,
      sample.time_to_first_progress_ms,
      sample.client_headers_sent_at,
      sample.client_headers_sent_at_ms,
      sample.client_first_write_at,
      sample.client_first_write_at_ms,
      sample.time_to_client_first_write_ms,
      sample.stream_duration_ms,
      sample.timeout_phase,
      sample.timeout_limit_ms,
      sample.timeout_response_control_lost,
      sample.response_forwarding_started,
      sample.matched_current_rule,
      sample.blocked_by_gateway,
      sample.upstream_stream_terminated,
      sample.internal_retry_attempt_index,
      sample.internal_retry_remaining,
      sample.final_action,
      sample.upstream_http_status,
      sample.client_http_status,
      sample.request_summary?.body_bytes,
      sample.request_summary?.body_sha256,
      sample.request_payload_excerpt,
      sample.failure_summary?.code,
      sample.failure_summary?.message,
    ].map((value) => {
      const text = value === null || value === undefined ? "" : `${value}`;
      return `"${text.replaceAll('"', '""')}"`;
    });
    lines.push(values.join(","));
  }
  return lines.join("\n");
}

function hasOwnValue(object, key) {
  return Object.prototype.hasOwnProperty.call(object || {}, key);
}

function normalizeAnalysisStringList(value) {
  if (Array.isArray(value)) {
    return value
      .map((entry) => normalizeNonEmptyString(entry))
      .filter(Boolean);
  }
  if (typeof value === "string") {
    return value
      .split(/[,\s]+/)
      .map((entry) => normalizeNonEmptyString(entry))
      .filter(Boolean);
  }
  return [];
}

function normalizeNumberList(value) {
  const rawValues = Array.isArray(value)
    ? value
    : typeof value === "string"
      ? value.split(/[,\s]+/)
      : value === null || value === undefined
        ? []
        : [value];
  return rawValues
    .map((entry) => Number.parseInt(`${entry}`.trim(), 10))
    .filter((entry) => Number.isInteger(entry));
}

function sampleModelFamily(sample) {
  return (
    normalizeNonEmptyString(sample?.effective_local_model_family) ||
    normalizeNonEmptyString(sample?.request_model_family) ||
    normalizeModelFamily(
      sample?.request_model || sample?.effective_local_model || sample?.model || sample?.upstream_model,
    )
  );
}

function sampleReasoningEffort(sample) {
  return (
    normalizeReasoningEffort(sample?.request_reasoning_effort) ||
    normalizeReasoningEffort(sample?.reasoning_effort) ||
    null
  );
}

function sampleHasAnalysisField(sample, field) {
  if (!sample) {
    return false;
  }
  if (field === "reasoning_tokens") {
    return Number.isFinite(Number(sample.reasoning_tokens));
  }
  if (field === "final_answer_only") {
    return hasOwnValue(sample, "final_answer_only");
  }
  if (field === "commentary_observed") {
    return hasOwnValue(sample, "commentary_observed") || hasOwnValue(sample, "has_commentary");
  }
  if (field === "duration_total_ms") {
    return Number.isFinite(Number(sample.duration_total_ms));
  }
  if (field === "output_tokens") {
    return Number.isFinite(Number(sample.output_tokens)) || Number.isFinite(Number(sample.total_tokens));
  }
  if (field === "model_family") {
    return Boolean(sampleModelFamily(sample));
  }
  if (field === "reasoning_effort") {
    return Boolean(sampleReasoningEffort(sample));
  }
  if (field === "status") {
    return (
      Boolean(sample.final_action) ||
      Number.isFinite(Number(sample.client_http_status)) ||
      Number.isFinite(Number(sample.upstream_http_status))
    );
  }
  if (field === "retry_status") {
    return (
      hasOwnValue(sample, "internal_retry_attempt_index") ||
      hasOwnValue(sample, "internal_retry_remaining")
    );
  }
  if (field === "blocked_status") {
    return hasOwnValue(sample, "blocked_by_gateway");
  }
  return false;
}

function calculateFieldCoverage(samples) {
  const entries = Array.isArray(samples) ? samples : [];
  const total = entries.length;
  const coverage = {};
  for (const field of REASONING_ANALYSIS_FIELDS) {
    const count = entries.filter((sample) => sampleHasAnalysisField(sample, field)).length;
    coverage[field] = total === 0 ? 0 : roundMetric(count / total, 6);
  }
  return coverage;
}

function decideReasoningAnalysisValue(fieldCoverage, sampleCount) {
  const missingCoreFields = REASONING_ANALYSIS_CORE_FIELDS.filter(
    (field) => Number(fieldCoverage?.[field] || 0) <= 0,
  );
  if (sampleCount <= 0) {
    return {
      analysis_value: "no_analysis_value",
      can_build_reasoning_features: false,
      can_build_candidate_patterns: false,
      missing_core_fields: REASONING_ANALYSIS_CORE_FIELDS,
      decision_reason: "没有可用于 reasoning 行为分析的结构化样本。",
    };
  }
  if (missingCoreFields.length > 0) {
    return {
      analysis_value: "no_analysis_value",
      can_build_reasoning_features: false,
      can_build_candidate_patterns: false,
      missing_core_fields: missingCoreFields,
      decision_reason: `缺少核心字段：${missingCoreFields.join(", ")}。`,
    };
  }
  const missingSupportFields = [
    "duration_total_ms",
    "output_tokens",
    "model_family",
    "reasoning_effort",
  ].filter((field) => Number(fieldCoverage?.[field] || 0) <= 0);
  if (missingSupportFields.length > 0) {
    return {
      analysis_value: "partial",
      can_build_reasoning_features: true,
      can_build_candidate_patterns: false,
      missing_core_fields: [],
      decision_reason: `辅助字段不足：${missingSupportFields.join(", ")}；只能展示覆盖率，不能给强候选结论。`,
    };
  }
  return {
    analysis_value: "valuable",
    can_build_reasoning_features: true,
    can_build_candidate_patterns: true,
    missing_core_fields: [],
    decision_reason: "核心字段覆盖率足够，可以进入特征分析。",
  };
}

function buildReasoningAnalysisProfile(payload = {}, dataSource = "runtime") {
  const filters = payload?.filters || {};
  const conditions = payload?.conditions || {};
  const reasoningTokens = normalizeNumberList(
    conditions.reasoning_tokens ?? filters.reasoning_tokens ?? [516],
  );
  return {
    name: REASONING_ANALYSIS_PROFILE_NAME,
    data_source: dataSource,
    filters: {
      date_from: normalizeDateKeyInput(filters.date_from ?? payload?.date_from) || null,
      date_to: normalizeDateKeyInput(filters.date_to ?? payload?.date_to) || null,
      model_family: normalizeAnalysisStringList(filters.model_family),
      model: normalizeAnalysisStringList(filters.model),
      reasoning_effort: normalizeAnalysisStringList(filters.reasoning_effort),
      status: normalizeNonEmptyString(filters.status) || "any",
      include_retries: filters.include_retries !== false,
      include_blocked: filters.include_blocked !== false,
    },
    conditions: {
      reasoning_tokens: reasoningTokens.length > 0 ? reasoningTokens : [516],
      reasoning_tokens_mode:
        normalizeNonEmptyString(conditions.reasoning_tokens_mode) || "equals_or_outlier",
      final_answer_only:
        conditions.final_answer_only === undefined ? true : Boolean(conditions.final_answer_only),
      commentary_not_observed:
        conditions.commentary_not_observed === undefined
          ? true
          : Boolean(conditions.commentary_not_observed),
      time_normalization_deviation:
        normalizeNonEmptyString(conditions.time_normalization_deviation) || "high",
    },
    baseline: {
      group_by: ["model_family", "reasoning_effort", "token_scale_bucket"],
      compare_with_non_candidate_samples: true,
    },
  };
}

function sampleMatchesReasoningAnalysisFilters(sample, profile) {
  const filters = profile?.filters || {};
  const modelFamilies = normalizeAnalysisStringList(filters.model_family);
  if (modelFamilies.length > 0 && !modelFamilies.includes(sampleModelFamily(sample))) {
    return false;
  }
  const models = normalizeAnalysisStringList(filters.model);
  if (
    models.length > 0 &&
    !models.includes(sample?.request_model) &&
    !models.includes(sample?.effective_local_model)
  ) {
    return false;
  }
  const efforts = normalizeAnalysisStringList(filters.reasoning_effort);
  if (efforts.length > 0 && !efforts.includes(sampleReasoningEffort(sample))) {
    return false;
  }
  if (filters.include_retries === false && Number(sample?.internal_retry_attempt_index || 0) > 0) {
    return false;
  }
  if (filters.include_blocked === false && sample?.blocked_by_gateway) {
    return false;
  }
  const status = normalizeNonEmptyString(filters.status) || "any";
  if (status !== "any") {
    if (status === "blocked" && !sample?.blocked_by_gateway) {
      return false;
    }
    if (status === "success" && Number(sample?.client_http_status || 0) >= 400) {
      return false;
    }
    if (status === "upstream_failed" && sample?.final_action !== "upstream_fetch_failed") {
      return false;
    }
    if (status === "gateway_rejected" && sample?.final_action !== "request_rejected") {
      return false;
    }
  }
  return true;
}

function sampleHasHighTimeNormalizationDeviation(sample, profile) {
  const condition = profile?.conditions?.time_normalization_deviation || "high";
  if (condition !== "high") {
    return true;
  }
  return Number(sample?.time_normalization_deviation || 0) >= 0.5;
}

function sampleMatchesCandidateProfile(sample, profile) {
  const conditions = profile?.conditions || {};
  const tokens = normalizeNumberList(conditions.reasoning_tokens);
  if (tokens.length > 0 && !tokens.includes(Number(sample?.reasoning_tokens))) {
    return false;
  }
  if (conditions.final_answer_only === true && sample?.final_answer_only !== true) {
    return false;
  }
  const commentaryObserved = Boolean(sample?.commentary_observed ?? sample?.has_commentary);
  if (conditions.commentary_not_observed === true && commentaryObserved) {
    return false;
  }
  return sampleHasHighTimeNormalizationDeviation(sample, profile);
}

function averageForSamples(samples, getter) {
  return roundMetric(averageMetric(samples, getter) ?? 0, 6);
}

function buildAnalysisSamplesPreview(samples) {
  return (Array.isArray(samples) ? samples : []).slice(0, 20).map((sample) => ({
    sample_id: sample.sample_id || null,
    ts: sample.ts || null,
    request_model: sample.request_model || sample.effective_local_model || sample.model || null,
    model_family: sampleModelFamily(sample) || null,
    reasoning_effort: sampleReasoningEffort(sample) || null,
    reasoning_tokens: Number.isFinite(Number(sample.reasoning_tokens))
      ? Number(sample.reasoning_tokens)
      : null,
    output_tokens: Number.isFinite(Number(sample.output_tokens)) ? Number(sample.output_tokens) : null,
    total_tokens: Number.isFinite(Number(sample.total_tokens)) ? Number(sample.total_tokens) : null,
    duration_total_ms: Number.isFinite(Number(sample.duration_total_ms))
      ? Number(sample.duration_total_ms)
      : null,
    output_tps: Number.isFinite(Number(sample.output_tps)) ? Number(sample.output_tps) : null,
    time_normalization_deviation: Number.isFinite(Number(sample.time_normalization_deviation))
      ? Number(sample.time_normalization_deviation)
      : null,
    final_answer_only: Boolean(sample.final_answer_only),
    commentary_observed: Boolean(sample.commentary_observed ?? sample.has_commentary),
    final_action: sample.final_action || null,
    client_http_status: Number.isFinite(Number(sample.client_http_status))
      ? Number(sample.client_http_status)
      : null,
    matched_current_rule: Boolean(sample.matched_current_rule),
    blocked_by_gateway: Boolean(sample.blocked_by_gateway),
    internal_retry_attempt_index: Number.isFinite(Number(sample.internal_retry_attempt_index))
      ? Number(sample.internal_retry_attempt_index)
      : null,
  }));
}

function buildFeatureAnalysisFromSamples(samples, profile) {
  const allSamples = (Array.isArray(samples) ? samples : []).map(clonePlainSample);
  const filteredSamples = allSamples.filter((sample) =>
    sampleMatchesReasoningAnalysisFilters(sample, profile),
  );
  const fieldCoverage = calculateFieldCoverage(filteredSamples);
  const valueDecision = decideReasoningAnalysisValue(fieldCoverage, filteredSamples.length);
  const baseResult = {
    ok: true,
    analysis_profile: profile?.name || REASONING_ANALYSIS_PROFILE_NAME,
    analysis_profile_detail: profile,
    analysis_value: valueDecision.analysis_value,
    conclusion:
      valueDecision.analysis_value === "no_analysis_value"
        ? "no_analysis_value"
        : valueDecision.analysis_value === "partial"
          ? "insufficient_fields"
          : "not_observed",
    field_coverage: fieldCoverage,
    missing_core_fields: valueDecision.missing_core_fields,
    decision_reason: valueDecision.decision_reason,
    sample_count: filteredSamples.length,
    candidate_summary: {
      candidate_count: 0,
      candidate_ratio: 0,
      reasoning_516_count: filteredSamples.filter((sample) => Number(sample.reasoning_tokens) === 516).length,
      commentary_not_observed_count: filteredSamples.filter(
        (sample) => !(sample.commentary_observed ?? sample.has_commentary),
      ).length,
      high_time_normalization_deviation_count: filteredSamples.filter((sample) =>
        sampleHasHighTimeNormalizationDeviation(sample, profile),
      ).length,
      last_seen_at: null,
    },
    baseline_comparison: {
      baseline_count: 0,
      candidate_avg_time_normalization_deviation: 0,
      baseline_avg_time_normalization_deviation: 0,
      candidate_final_answer_only_ratio: 0,
      baseline_final_answer_only_ratio: 0,
      candidate_commentary_not_observed_ratio: 0,
      baseline_commentary_not_observed_ratio: 0,
    },
    samples_preview: buildAnalysisSamplesPreview(filteredSamples),
  };
  if (valueDecision.analysis_value !== "valuable") {
    return baseResult;
  }

  const candidateSamples = filteredSamples.filter((sample) =>
    sampleMatchesCandidateProfile(sample, profile),
  );
  const candidateIds = new Set(candidateSamples.map((sample) => sample.sample_id || sample.attempt_id));
  const baselineSamples = filteredSamples.filter(
    (sample) => !candidateIds.has(sample.sample_id || sample.attempt_id),
  );
  const candidateCount = candidateSamples.length;
  const baselineCount = baselineSamples.length;
  const candidateRatio =
    filteredSamples.length === 0 ? 0 : roundMetric(candidateCount / filteredSamples.length, 6);
  const baselineFinalOnlyRatio =
    baselineCount === 0
      ? 0
      : roundMetric(
          baselineSamples.filter((sample) => sample.final_answer_only).length / baselineCount,
          6,
        );
  const baselineCommentaryNotObservedRatio =
    baselineCount === 0
      ? 0
      : roundMetric(
          baselineSamples.filter((sample) => !(sample.commentary_observed ?? sample.has_commentary))
            .length / baselineCount,
          6,
        );
  let conclusion = "not_observed";
  if (candidateCount > 0) {
    if (
      baselineCount > 0 &&
      baselineFinalOnlyRatio >= 0.5 &&
      baselineCommentaryNotObservedRatio >= 0.5
    ) {
      conclusion = "high_false_positive_risk";
    } else if (candidateCount >= 3) {
      conclusion = "strong_candidate";
    } else {
      conclusion = "candidate";
    }
  }
  return {
    ...baseResult,
    conclusion,
    candidate_summary: {
      candidate_count: candidateCount,
      candidate_ratio: candidateRatio,
      reasoning_516_count: candidateSamples.filter((sample) => Number(sample.reasoning_tokens) === 516)
        .length,
      final_answer_only_count: candidateSamples.filter((sample) => sample.final_answer_only).length,
      commentary_not_observed_count: candidateSamples.filter(
        (sample) => !(sample.commentary_observed ?? sample.has_commentary),
      ).length,
      high_time_normalization_deviation_count: candidateSamples.filter((sample) =>
        sampleHasHighTimeNormalizationDeviation(sample, profile),
      ).length,
      last_seen_at:
        candidateSamples
          .map((sample) => sample.ts)
          .filter(Boolean)
          .sort()
          .slice(-1)[0] || null,
    },
    baseline_comparison: {
      baseline_count: baselineCount,
      candidate_avg_time_normalization_deviation: averageForSamples(
        candidateSamples,
        (sample) => sample.time_normalization_deviation,
      ),
      baseline_avg_time_normalization_deviation: averageForSamples(
        baselineSamples,
        (sample) => sample.time_normalization_deviation,
      ),
      candidate_final_answer_only_ratio:
        candidateCount === 0
          ? 0
          : roundMetric(
              candidateSamples.filter((sample) => sample.final_answer_only).length / candidateCount,
              6,
            ),
      baseline_final_answer_only_ratio: baselineFinalOnlyRatio,
      candidate_commentary_not_observed_ratio:
        candidateCount === 0
          ? 0
          : roundMetric(
              candidateSamples.filter((sample) => !(sample.commentary_observed ?? sample.has_commentary))
                .length / candidateCount,
              6,
            ),
      baseline_commentary_not_observed_ratio: baselineCommentaryNotObservedRatio,
    },
    samples_preview: buildAnalysisSamplesPreview(
      candidateSamples.length > 0 ? candidateSamples : filteredSamples,
    ),
  };
}

function execFileText(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    execFile(command, args, { windowsHide: true, ...options }, (error, stdout, stderr) => {
      if (error) {
        error.stdout = stdout;
        error.stderr = stderr;
        reject(error);
        return;
      }
      resolve(`${stdout || ""}`);
    });
  });
}

function normalizeOptionalPath(value) {
  const text = typeof value === "string" ? value.trim() : "";
  return text ? path.resolve(text) : null;
}

function buildHistoricalImportSources(payload = {}) {
  const home = process.env.USERPROFILE || process.env.HOME || "";
  const requested = payload?.source_paths || {};
  const hasRequestedSources = Object.keys(requested).length > 0;
  const sources = [];
  const pushSource = (sourceType, sourcePath) => {
    if (!sourcePath) {
      return;
    }
    sources.push({
      source_type: sourceType,
      path: sourcePath,
      status: fs.existsSync(sourcePath) ? "pending" : "missing",
    });
  };
  pushSource(
    "cc_switch_sqlite",
    normalizeOptionalPath(requested.cc_switch_db) ||
      (!hasRequestedSources && home ? path.join(home, ".cc-switch", "cc-switch.db") : null),
  );
  pushSource(
    "codex_logs_sqlite",
    normalizeOptionalPath(requested.codex_logs_db) ||
      (!hasRequestedSources && home ? path.join(home, ".codex", "sqlite", "logs_2.sqlite") : null),
  );
  pushSource(
    "codex_logs_sqlite",
    normalizeOptionalPath(requested.codex_logs_db_alt) ||
      (!hasRequestedSources && home ? path.join(home, ".codex", "logs_2.sqlite") : null),
  );
  pushSource(
    "codex_sessions_jsonl",
    normalizeOptionalPath(requested.codex_sessions_root) ||
      (!hasRequestedSources && home ? path.join(home, ".codex", "sessions") : null),
  );
  const seen = new Set();
  return sources.filter((source) => {
    const key = `${source.source_type}|${source.path}`.toLowerCase();
    if (seen.has(key)) {
      return false;
    }
    seen.add(key);
    return true;
  });
}

async function sqliteJsonRows(databasePath, sql) {
  const stdout = await execFileText("sqlite3", ["-json", databasePath, sql], {
    maxBuffer: 16 * 1024 * 1024,
  });
  const text = stdout.trim();
  if (!text) {
    return [];
  }
  const parsed = JSON.parse(text);
  return Array.isArray(parsed) ? parsed : [];
}

async function sqliteJsonRowsSafe(databasePath, sql) {
  try {
    return await sqliteJsonRows(databasePath, sql);
  } catch {
    return [];
  }
}

async function sqliteTableColumns(databasePath, tableName) {
  const rows = await sqliteJsonRowsSafe(databasePath, `PRAGMA table_info(${tableName});`);
  return rows.map((row) => normalizeNonEmptyString(row.name)).filter(Boolean);
}

function columnsIncludeAny(columnSet, aliases) {
  return aliases.some((alias) => columnSet.has(alias.toLowerCase()));
}

function buildFieldCoverageFromSqlColumns(columnRows) {
  const totalRows = columnRows.reduce((sum, row) => sum + Number(row.row_count || 0), 0);
  const coveredRows = Object.fromEntries(REASONING_ANALYSIS_FIELDS.map((field) => [field, 0]));
  const aliases = {
    reasoning_tokens: ["reasoning_tokens", "output_reasoning_tokens"],
    final_answer_only: ["final_answer_only"],
    commentary_observed: ["commentary_observed", "has_commentary"],
    duration_total_ms: ["duration_total_ms", "duration_ms", "latency_ms"],
    output_tokens: ["output_tokens", "completion_tokens", "total_tokens"],
    model_family: ["model_family", "effective_local_model_family", "model", "request_model"],
    reasoning_effort: ["reasoning_effort", "request_reasoning_effort"],
    status: ["status_code", "client_http_status", "upstream_http_status", "final_action"],
    retry_status: ["retry_count", "internal_retry_attempt_index", "internal_retry_remaining"],
    blocked_status: ["blocked_by_gateway"],
  };
  for (const row of columnRows) {
    const rowCount = Number(row.row_count || 0);
    const columnSet = new Set((row.columns || []).map((column) => `${column}`.toLowerCase()));
    for (const field of REASONING_ANALYSIS_FIELDS) {
      if (columnsIncludeAny(columnSet, aliases[field] || [field])) {
        coveredRows[field] += rowCount;
      }
    }
  }
  return Object.fromEntries(
    REASONING_ANALYSIS_FIELDS.map((field) => [
      field,
      totalRows === 0 ? 0 : roundMetric(coveredRows[field] / totalRows, 6),
    ]),
  );
}

function createEmptyHistoricalImportResult(sourceCount = 0) {
  return {
    summary: {
      source_count: sourceCount,
      total_requests: 0,
      successful_requests: 0,
      failed_requests: 0,
      total_input_tokens: 0,
      total_output_tokens: 0,
      avg_latency_ms: 0,
      codex_log_rows: 0,
      session_file_count: 0,
      session_total_bytes: 0,
    },
    sources: [],
    cc_switch: { by_model: [], by_status: [], by_provider: [], recent_daily: [] },
    codex_logs: { by_level: [], by_target: [], keyword_hits: [] },
    sessions: { file_count: 0, total_bytes: 0, top_files: [] },
    preflight: null,
    feature_analysis: null,
  };
}

async function preflightCcSwitchSource(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: {},
      column_row: { row_count: 0, columns: [] },
    };
  }
  const columns = await sqliteTableColumns(source.path, "proxy_request_logs");
  const summaryRows = await sqliteJsonRowsSafe(
    source.path,
    "SELECT count(*) AS total_requests, " +
      "sum(CASE WHEN status_code >= 200 AND status_code < 400 THEN 1 ELSE 0 END) AS successful_requests, " +
      "sum(CASE WHEN status_code >= 400 OR status_code IS NULL THEN 1 ELSE 0 END) AS failed_requests, " +
      "sum(COALESCE(input_tokens,0)) AS total_input_tokens, " +
      "sum(COALESCE(output_tokens,0)) AS total_output_tokens, " +
      "avg(COALESCE(duration_ms, latency_ms)) AS avg_latency_ms " +
      "FROM proxy_request_logs;",
  );
  const summary = summaryRows[0] || {};
  const rowCount = Number(summary.total_requests || 0);
  return {
    source: {
      ...source,
      status: "preflight_completed",
      row_count: rowCount,
      columns,
    },
    summary: {
      total_requests: rowCount,
      successful_requests: Number(summary.successful_requests || 0),
      failed_requests: Number(summary.failed_requests || 0),
      total_input_tokens: Number(summary.total_input_tokens || 0),
      total_output_tokens: Number(summary.total_output_tokens || 0),
      avg_latency_ms: roundMetric(Number(summary.avg_latency_ms), 2),
    },
    column_row: { row_count: rowCount, columns },
  };
}

async function preflightCodexLogsSource(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: {},
      keyword_hits: [],
    };
  }
  const columns = await sqliteTableColumns(source.path, "logs");
  const totalRows = await sqliteJsonRowsSafe(source.path, "SELECT count(*) AS row_count FROM logs;");
  const keywordHits = await sqliteJsonRowsSafe(
    source.path,
    "SELECT 'reasoning_tokens' AS keyword, count(*) AS count FROM logs WHERE feedback_log_body LIKE '%reasoning_tokens%' " +
      "UNION ALL SELECT 'final_answer', count(*) FROM logs WHERE feedback_log_body LIKE '%final_answer%' " +
      "UNION ALL SELECT 'commentary', count(*) FROM logs WHERE feedback_log_body LIKE '%commentary%' " +
      "UNION ALL SELECT '502', count(*) FROM logs WHERE feedback_log_body LIKE '%502%';",
  );
  const rowCount = Number(totalRows[0]?.row_count || 0);
  return {
    source: {
      ...source,
      status: "preflight_completed",
      row_count: rowCount,
      columns,
    },
    summary: { codex_log_rows: rowCount },
    keyword_hits: keywordHits,
  };
}

async function preflightSessionSource(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: {},
      sessions: { file_count: 0, total_bytes: 0, top_files: [] },
    };
  }
  const files = await walkSessionFiles(source.path);
  const totalBytes = files.reduce((sum, file) => sum + Number(file.bytes || 0), 0);
  const topFiles = [...files]
    .sort((left, right) => Number(right.bytes || 0) - Number(left.bytes || 0))
    .slice(0, 20);
  return {
    source: {
      ...source,
      status: "preflight_completed",
      row_count: files.length,
    },
    summary: {
      session_file_count: files.length,
      session_total_bytes: totalBytes,
    },
    sessions: {
      file_count: files.length,
      total_bytes: totalBytes,
      scanned_file_limit: HISTORICAL_IMPORT_SESSION_FILE_LIMIT,
      top_files: topFiles,
    },
  };
}

async function buildHistoricalImportPreflight(sources) {
  const result = createEmptyHistoricalImportResult(sources.length);
  const columnRows = [];
  const keywordHits = [];
  for (const source of sources) {
    let part;
    if (source.source_type === "cc_switch_sqlite") {
      part = await preflightCcSwitchSource(source);
      columnRows.push(part.column_row);
    } else if (source.source_type === "codex_logs_sqlite") {
      part = await preflightCodexLogsSource(source);
      keywordHits.push(...(part.keyword_hits || []));
    } else if (source.source_type === "codex_sessions_jsonl") {
      part = await preflightSessionSource(source);
      result.sessions = part.sessions || result.sessions;
    } else {
      part = { source: { ...source, status: "skipped" }, summary: {} };
    }
    result.sources.push(part.source);
    for (const [key, value] of Object.entries(part.summary || {})) {
      if (typeof value === "number") {
        result.summary[key] = roundMetric(Number(result.summary[key] || 0) + value, 2);
      }
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  result.codex_logs.keyword_hits = keywordHits;
  const fieldCoverage = buildFieldCoverageFromSqlColumns(columnRows);
  const valueDecision = decideReasoningAnalysisValue(
    fieldCoverage,
    columnRows.reduce((sum, row) => sum + Number(row?.row_count || 0), 0),
  );
  const preflight = {
    analysis_value: valueDecision.analysis_value,
    can_build_reasoning_features: valueDecision.can_build_reasoning_features,
    can_build_candidate_patterns: valueDecision.can_build_candidate_patterns,
    field_coverage: fieldCoverage,
    missing_core_fields: valueDecision.missing_core_fields,
    decision_reason: valueDecision.decision_reason,
    sources: result.sources,
  };
  result.preflight = preflight;
  result.feature_analysis = buildHistoricalFeatureAnalysisFromPreflight(preflight);
  return result;
}

function buildHistoricalFeatureAnalysisFromPreflight(preflight) {
  return {
    ok: true,
    analysis_profile: REASONING_ANALYSIS_PROFILE_NAME,
    analysis_value: preflight?.analysis_value || "no_analysis_value",
    conclusion:
      preflight?.analysis_value === "valuable"
        ? "not_observed"
        : preflight?.analysis_value === "partial"
          ? "insufficient_fields"
          : "no_analysis_value",
    field_coverage: preflight?.field_coverage || {},
    missing_core_fields: preflight?.missing_core_fields || [],
    decision_reason: preflight?.decision_reason || "历史数据缺少 reasoning 行为分析字段。",
    candidate_summary: { candidate_count: 0, candidate_ratio: 0 },
    baseline_comparison: { baseline_count: 0 },
    samples_preview: [],
  };
}

function buildHistoricalFeatureAnalysisFromJob(job, payload = {}) {
  if (!job) {
    return buildHistoricalFeatureAnalysisFromPreflight({
      analysis_value: "no_analysis_value",
      field_coverage: {},
      missing_core_fields: REASONING_ANALYSIS_CORE_FIELDS,
      decision_reason: "没有可分析的历史导入任务。",
    });
  }
  if (job.result?.feature_analysis || job.feature_analysis) {
    return job.result?.feature_analysis || job.feature_analysis;
  }
  const preflight = job.result?.preflight || job.preflight;
  if (!preflight || preflight.analysis_value !== "valuable") {
    return buildHistoricalFeatureAnalysisFromPreflight(preflight);
  }
  const profile = buildReasoningAnalysisProfile(payload, "historical_import");
  return buildFeatureAnalysisFromSamples(job.result?.analysis_samples || [], profile);
}

async function analyzeCcSwitchDatabase(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: { total_requests: 0, successful_requests: 0, failed_requests: 0 },
      cc_switch: { by_model: [], by_status: [], by_provider: [], recent_daily: [] },
    };
  }
  const countRows = await sqliteJsonRows(
    source.path,
    "SELECT count(*) AS total_requests, " +
      "sum(CASE WHEN status_code >= 200 AND status_code < 400 THEN 1 ELSE 0 END) AS successful_requests, " +
      "sum(CASE WHEN status_code >= 400 OR status_code IS NULL THEN 1 ELSE 0 END) AS failed_requests, " +
      "sum(COALESCE(input_tokens,0)) AS total_input_tokens, " +
      "sum(COALESCE(output_tokens,0)) AS total_output_tokens, " +
      "avg(COALESCE(duration_ms, latency_ms)) AS avg_latency_ms " +
      "FROM proxy_request_logs;",
  );
  const byModel = await sqliteJsonRows(
    source.path,
    "SELECT COALESCE(NULLIF(model,''), NULLIF(request_model,''), 'unknown') AS model, " +
      "count(*) AS count, " +
      "sum(CASE WHEN status_code >= 200 AND status_code < 400 THEN 1 ELSE 0 END) AS success_count, " +
      "sum(CASE WHEN status_code >= 400 OR status_code IS NULL THEN 1 ELSE 0 END) AS failure_count, " +
      "sum(COALESCE(input_tokens,0)) AS input_tokens, " +
      "sum(COALESCE(output_tokens,0)) AS output_tokens, " +
      "avg(COALESCE(duration_ms, latency_ms)) AS avg_duration_ms " +
      "FROM proxy_request_logs GROUP BY model ORDER BY count DESC LIMIT 20;",
  );
  const byStatus = await sqliteJsonRows(
    source.path,
    "SELECT COALESCE(status_code, -1) AS status_code, count(*) AS count " +
      "FROM proxy_request_logs GROUP BY status_code ORDER BY count DESC LIMIT 20;",
  );
  const byProvider = await sqliteJsonRows(
    source.path,
    "SELECT COALESCE(NULLIF(provider_id,''), NULLIF(provider_type,''), 'unknown') AS provider, " +
      "count(*) AS count, avg(COALESCE(duration_ms, latency_ms)) AS avg_duration_ms " +
      "FROM proxy_request_logs GROUP BY provider ORDER BY count DESC LIMIT 20;",
  );
  const recentDaily = await sqliteJsonRows(
    source.path,
    "SELECT substr(created_at, 1, 10) AS date, count(*) AS count, " +
      "sum(COALESCE(input_tokens,0)) AS input_tokens, sum(COALESCE(output_tokens,0)) AS output_tokens, " +
      "avg(COALESCE(duration_ms, latency_ms)) AS avg_duration_ms " +
      "FROM proxy_request_logs WHERE created_at IS NOT NULL GROUP BY date ORDER BY date DESC LIMIT 31;",
  );
  const summary = countRows[0] || {};
  return {
    source: {
      ...source,
      status: "completed",
      row_count: Number(summary.total_requests || 0),
    },
    summary: {
      total_requests: Number(summary.total_requests || 0),
      successful_requests: Number(summary.successful_requests || 0),
      failed_requests: Number(summary.failed_requests || 0),
      total_input_tokens: Number(summary.total_input_tokens || 0),
      total_output_tokens: Number(summary.total_output_tokens || 0),
      avg_latency_ms: roundMetric(Number(summary.avg_latency_ms), 2),
    },
    cc_switch: {
      by_model: byModel,
      by_status: byStatus,
      by_provider: byProvider,
      recent_daily: recentDaily,
    },
  };
}

async function analyzeCodexLogsDatabase(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: { codex_log_rows: 0 },
      codex_logs: { by_level: [], by_target: [], keyword_hits: [] },
    };
  }
  const totalRows = await sqliteJsonRows(source.path, "SELECT count(*) AS row_count FROM logs;");
  const byLevel = await sqliteJsonRows(
    source.path,
    "SELECT COALESCE(NULLIF(level,''), 'unknown') AS level, count(*) AS count " +
      "FROM logs GROUP BY level ORDER BY count DESC LIMIT 20;",
  );
  const byTarget = await sqliteJsonRows(
    source.path,
    "SELECT COALESCE(NULLIF(target,''), 'unknown') AS target, count(*) AS count " +
      "FROM logs GROUP BY target ORDER BY count DESC LIMIT 20;",
  );
  const keywordRows = await sqliteJsonRows(
    source.path,
    "SELECT 'reasoning_tokens' AS keyword, count(*) AS count FROM logs WHERE feedback_log_body LIKE '%reasoning_tokens%' " +
      "UNION ALL SELECT 'final_answer', count(*) FROM logs WHERE feedback_log_body LIKE '%final_answer%' " +
      "UNION ALL SELECT 'commentary', count(*) FROM logs WHERE feedback_log_body LIKE '%commentary%' " +
      "UNION ALL SELECT '502', count(*) FROM logs WHERE feedback_log_body LIKE '%502%';",
  );
  const rowCount = Number(totalRows[0]?.row_count || 0);
  return {
    source: {
      ...source,
      status: "completed",
      row_count: rowCount,
    },
    summary: {
      codex_log_rows: rowCount,
    },
    codex_logs: {
      by_level: byLevel,
      by_target: byTarget,
      keyword_hits: keywordRows,
    },
  };
}

async function walkSessionFiles(rootPath, limit = HISTORICAL_IMPORT_SESSION_FILE_LIMIT) {
  const files = [];
  const stack = [rootPath];
  while (stack.length > 0 && files.length < limit) {
    const current = stack.pop();
    let entries = [];
    try {
      entries = await readdir(current, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const entry of entries) {
      const entryPath = path.join(current, entry.name);
      if (entry.isDirectory()) {
        stack.push(entryPath);
        continue;
      }
      if (!entry.isFile() || !entry.name.endsWith(".jsonl")) {
        continue;
      }
      try {
        const stat = await fs.promises.stat(entryPath);
        files.push({
          path: entryPath,
          bytes: stat.size,
          modified_at: stat.mtime.toISOString(),
        });
      } catch {
        // 文件可能在扫描时被移动，忽略即可。
      }
      if (files.length >= limit) {
        break;
      }
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  return files;
}

async function analyzeCodexSessionFiles(source) {
  if (!fs.existsSync(source.path)) {
    return {
      source: { ...source, status: "missing" },
      summary: { session_file_count: 0, session_total_bytes: 0 },
      sessions: { file_count: 0, total_bytes: 0, top_files: [] },
    };
  }
  const files = await walkSessionFiles(source.path);
  const totalBytes = files.reduce((sum, file) => sum + Number(file.bytes || 0), 0);
  const topFiles = [...files]
    .sort((left, right) => Number(right.bytes || 0) - Number(left.bytes || 0))
    .slice(0, 20);
  return {
    source: {
      ...source,
      status: "completed",
      row_count: files.length,
    },
    summary: {
      session_file_count: files.length,
      session_total_bytes: totalBytes,
    },
    sessions: {
      file_count: files.length,
      total_bytes: totalBytes,
      scanned_file_limit: HISTORICAL_IMPORT_SESSION_FILE_LIMIT,
      top_files: topFiles,
    },
  };
}

function mergeHistoricalImportResult(base, part) {
  base.sources.push(part.source);
  for (const [key, value] of Object.entries(part.summary || {})) {
    if (typeof value === "number") {
      base.summary[key] = roundMetric(Number(base.summary[key] || 0) + value, 2);
    }
  }
  if (part.cc_switch) {
    base.cc_switch = part.cc_switch;
  }
  if (part.codex_logs) {
    if (!base.codex_logs) {
      base.codex_logs = part.codex_logs;
    } else {
      base.codex_logs.by_level.push(...(part.codex_logs.by_level || []));
      base.codex_logs.by_target.push(...(part.codex_logs.by_target || []));
      base.codex_logs.keyword_hits.push(...(part.codex_logs.keyword_hits || []));
    }
  }
  if (part.sessions) {
    base.sessions = part.sessions;
  }
}

function buildHistoricalImportJobPublic(job) {
  if (!job) {
    return null;
  }
  return {
    job_id: job.job_id,
    status: job.status,
    created_at: job.created_at,
    started_at: job.started_at,
    finished_at: job.finished_at,
    error_message: job.error_message,
    output_path: job.output_path,
    progress: {
      total_sources: job.total_sources,
      processed_sources: job.processed_sources,
      percent:
        job.total_sources > 0
          ? roundMetric(Math.min(1, job.processed_sources / job.total_sources), 4)
          : 0,
      current_step: job.current_step,
    },
    summary: job.result?.summary || job.summary || null,
    preflight: job.result?.preflight || job.preflight || null,
    feature_analysis: job.result?.feature_analysis || job.feature_analysis || null,
    sources: job.result?.sources || [],
    cc_switch: job.result?.cc_switch || { by_model: [], by_status: [], by_provider: [], recent_daily: [] },
    codex_logs: job.result?.codex_logs || { by_level: [], by_target: [], keyword_hits: [] },
    sessions: job.result?.sessions || { file_count: 0, total_bytes: 0, top_files: [] },
  };
}

function nextHistoricalImportJobId(state) {
  const sequence = state.next_job_sequence;
  state.next_job_sequence += 1;
  return `historical_import_${Date.now()}_${sequence}`;
}

function trimHistoricalImportJobs(state) {
  const jobs = [...state.jobs.values()].sort((left, right) =>
    `${right.created_at || ""}`.localeCompare(`${left.created_at || ""}`),
  );
  for (const job of jobs.slice(HISTORICAL_IMPORT_JOB_LIMIT)) {
    if (job.status === "running" || job.status === "queued") {
      continue;
    }
    state.jobs.delete(job.job_id);
  }
}

async function writeHistoricalImportSummary(runtime, job) {
  const outputRoot = path.join(runtime.paths.analyticsRoot, "imports", job.job_id);
  await mkdir(outputRoot, { recursive: true });
  const outputPath = path.join(outputRoot, "summary.json");
  const payload = {
    ok: true,
    generated_at: new Date().toISOString(),
    import_job: buildHistoricalImportJobPublic(job),
  };
  await writeFile(outputPath, `${JSON.stringify(payload, null, 2)}\n`, "utf8");
  return outputPath;
}

async function runHistoricalImportJob(runtime, job) {
  job.status = "running";
  job.started_at = new Date().toISOString();
  try {
    job.current_step = "preflight";
    const preflightResult = await buildHistoricalImportPreflight(job.sources);
    job.preflight = preflightResult.preflight;
    job.feature_analysis = preflightResult.feature_analysis;
    job.processed_sources = job.sources.length;
    if (job.preflight?.analysis_value === "no_analysis_value") {
      job.current_step = "no_analysis_value";
      job.result = preflightResult;
      job.summary = preflightResult.summary;
      job.output_path = await writeHistoricalImportSummary(runtime, job);
      job.status = "completed";
      job.finished_at = new Date().toISOString();
      runtime.historicalImports.last_summary = buildHistoricalImportJobPublic(job);
      return;
    }

    const result = {
      ...createEmptyHistoricalImportResult(job.sources.length),
      preflight: job.preflight,
      feature_analysis: job.feature_analysis,
    };
    job.processed_sources = 0;
    for (const source of job.sources) {
      job.current_step = source.source_type;
      let part;
      if (source.source_type === "cc_switch_sqlite") {
        part = await analyzeCcSwitchDatabase(source);
      } else if (source.source_type === "codex_logs_sqlite") {
        part = await analyzeCodexLogsDatabase(source);
      } else if (source.source_type === "codex_sessions_jsonl") {
        part = await analyzeCodexSessionFiles(source);
      } else {
        part = { source: { ...source, status: "skipped" }, summary: {} };
      }
      mergeHistoricalImportResult(result, part);
      job.processed_sources += 1;
      job.result = result;
      await new Promise((resolve) => setImmediate(resolve));
    }
    result.preflight = job.preflight;
    result.feature_analysis = buildHistoricalFeatureAnalysisFromJob(
      { ...job, result },
      { filters: {}, conditions: {} },
    );
    job.current_step = "completed";
    job.result = result;
    job.summary = result.summary;
    job.feature_analysis = result.feature_analysis;
    job.output_path = await writeHistoricalImportSummary(runtime, job);
    job.status = "completed";
    job.finished_at = new Date().toISOString();
    runtime.historicalImports.last_summary = buildHistoricalImportJobPublic(job);
  } catch (error) {
    job.status = "failed";
    job.error_message = `${error?.message || error}`;
    job.finished_at = new Date().toISOString();
    runtime.logger(
      `[analytics-error] historical import failed job=${job.job_id} message=${job.error_message}`,
    );
  }
}

function startHistoricalImportJob(runtime, payload = {}) {
  const sources = buildHistoricalImportSources(payload);
  const job = {
    job_id: nextHistoricalImportJobId(runtime.historicalImports),
    status: "queued",
    created_at: new Date().toISOString(),
    started_at: null,
    finished_at: null,
    error_message: null,
    output_path: null,
    sources,
    total_sources: sources.length,
    processed_sources: 0,
    current_step: "queued",
    summary: null,
    result: null,
  };
  runtime.historicalImports.jobs.set(job.job_id, job);
  trimHistoricalImportJobs(runtime.historicalImports);
  setImmediate(() => {
    runHistoricalImportJob(runtime, job);
  });
  return job;
}

function createMonitor() {
  return {
    started_at: new Date().toISOString(),
    next_log_seq: 1,
    log_entries: [],
    next_request_link_seq: 1,
    request_link_entries: [],
    request_link_entries_by_gateway_request_id: new Map(),
    total_proxy_request_count: 0,
    inspected_response_count: 0,
    bypassed_proxy_request_count: 0,
    bypassed_proxy_path_counts: {},
    failed_proxy_request_count: 0,
    active_proxy_request_count: 0,
    active_proxy_path_counts: {},
    matched_response_count: 0,
    matched_streaming_count: 0,
    matched_non_streaming_count: 0,
    blocked_response_count: 0,
    blocked_streaming_count: 0,
    blocked_non_streaming_count: 0,
    reasoning_blocked_response_count: 0,
    reasoning_blocked_streaming_count: 0,
    reasoning_blocked_non_streaming_count: 0,
    error_retry_blocked_response_count: 0,
    error_retry_blocked_streaming_count: 0,
    error_retry_blocked_non_streaming_count: 0,
    continuation_recovery_count: 0,
    continuation_recovery_success_count: 0,
    capacity_trigger_count: 0,
    capacity_retry_count: 0,
    capacity_pass_through_count: 0,
    capacity_return_502_count: 0,
    http_429_trigger_count: 0,
    http_429_retry_count: 0,
    http_429_pass_through_count: 0,
    http_429_return_502_count: 0,
    upstream_unavailable_trigger_count: 0,
    upstream_unavailable_retry_count: 0,
    upstream_unavailable_pass_through_count: 0,
    upstream_unavailable_return_502_count: 0,
    http_4xx_trigger_count: 0,
    http_4xx_retry_count: 0,
    http_4xx_pass_through_count: 0,
    http_4xx_return_502_count: 0,
    http_5xx_trigger_count: 0,
    http_5xx_retry_count: 0,
    http_5xx_pass_through_count: 0,
    http_5xx_return_502_count: 0,
    error_message_trigger_count: 0,
    error_message_retry_count: 0,
    error_message_pass_through_count: 0,
    error_message_return_502_count: 0,
    first_progress_timeout_count: 0,
    total_timeout_count: 0,
    timeout_retry_count: 0,
    timeout_return_502_count: 0,
    timeout_disconnect_after_forward_count: 0,
    observed_reasoning_counts: {},
    local_model_counts: {},
    upstream_model_counts: {},
    stream_model_counts: {},
    model_consistency: {
      total_checked: 0,
      matched: 0,
      mismatched: 0,
      unknown: 0,
    },
    model_family_anomalies: {
      low_context_family_count: 0,
    },
    single_request_anomalies: {
      model_drift_count: 0,
      fingerprint_drift_count: 0,
      rebuild_suspected_count: 0,
    },
    family_breakdown: createTrackedFamilyBreakdown(),
    suspicious_model_samples: [],
  };
}

function createProbeMonitor() {
  return {
    enabled: false,
    running: false,
    last_started_at: null,
    last_finished_at: null,
    last_target_model: null,
    last_target_family: null,
    total_runs: 0,
    skipped_runs: 0,
    pass_count: 0,
    warning_count: 0,
    violation_count: 0,
    transport_error_count: 0,
    indeterminate_count: 0,
    endpoint_success_counts: {},
    probe_type_counts: {
      long_context: 0,
      image_input: 0,
      response_structure: 0,
      identity_consistency: 0,
      knowledge_cutoff: 0,
    },
    warning_type_counts: {
      probe_response_structure_warning: 0,
      probe_identity_consistency_warning: 0,
      probe_knowledge_cutoff_warning: 0,
    },
    violation_type_counts: {
      probe_low_context_family_violation: 0,
      probe_image_input_violation: 0,
    },
    last_successful_endpoint: null,
    recent_samples: [],
  };
}

function createMonitorRecorder(monitor) {
  return (message) => {
    const entry = {
      seq: monitor.next_log_seq,
      at: new Date().toISOString(),
      message,
    };
    monitor.next_log_seq += 1;
    monitor.log_entries.push(entry);
    if (monitor.log_entries.length > LOG_ENTRY_LIMIT) {
      monitor.log_entries.splice(0, monitor.log_entries.length - LOG_ENTRY_LIMIT);
    }
    return entry;
  };
}

function createLogger(logPath, recordEntry, options = {}) {
  if (!logPath) {
    const logger = (message) => {
      const entry = recordEntry ? recordEntry(message) : { at: new Date().toISOString(), message };
      process.stdout.write(`${entry.at} ${entry.message}\n`);
    };
    logger.flush = async () => {};
    logger.updateOptions = () => {};
    return logger;
  }

  function resolveLoggerOptions(nextOptions = {}) {
    return {
      maxFileBytes: Number.isSafeInteger(nextOptions.max_file_bytes)
        ? nextOptions.max_file_bytes
        : Number.isSafeInteger(nextOptions.maxFileBytes)
          ? nextOptions.maxFileBytes
          : 50 * 1024 * 1024,
      retentionMaxBytes: Number.isSafeInteger(nextOptions.retention_max_bytes)
        ? nextOptions.retention_max_bytes
        : Number.isSafeInteger(nextOptions.retentionMaxBytes)
          ? nextOptions.retentionMaxBytes
          : 200 * 1024 * 1024,
      queueMaxBytes: Number.isSafeInteger(nextOptions.queue_max_bytes)
        ? nextOptions.queue_max_bytes
        : Number.isSafeInteger(nextOptions.queueMaxBytes)
          ? nextOptions.queueMaxBytes
          : LOG_WRITE_QUEUE_DEFAULT_MAX_BYTES,
      flushByteThreshold: Number.isSafeInteger(nextOptions.flush_byte_threshold)
        ? nextOptions.flush_byte_threshold
        : Number.isSafeInteger(nextOptions.flushByteThreshold)
          ? nextOptions.flushByteThreshold
          : LOG_FLUSH_BYTE_THRESHOLD,
      flushMaxDelayMs: Number.isSafeInteger(nextOptions.flush_max_delay_ms)
        ? nextOptions.flush_max_delay_ms
        : Number.isSafeInteger(nextOptions.flushMaxDelayMs)
          ? nextOptions.flushMaxDelayMs
          : LOG_FLUSH_MAX_DELAY_MS,
    };
  }

  let {
    maxFileBytes,
    retentionMaxBytes,
    queueMaxBytes,
    flushByteThreshold,
    flushMaxDelayMs,
  } = resolveLoggerOptions(options);
  let streamError = null;
  function createLogStream() {
    const nextStream = fs.createWriteStream(logPath, { flags: "a" });
    // WriteStream 的 error 必须被消费；磁盘故障不能变成 gateway 未处理异常。
    nextStream.on("error", (error) => {
      streamError = error;
    });
    return nextStream;
  }
  let stream = createLogStream();
  let currentBytes = 0;
  let queuedBytes = 0;
  let droppedFileWriteCount = 0;
  let pendingLines = [];
  let pendingBytes = 0;
  let flushTimer = null;
  try {
    currentBytes = fs.statSync(logPath).size;
  } catch {
    currentBytes = 0;
  }
  let fileQueue = Promise.resolve();

  async function closeCurrentStream() {
    const currentStream = stream;
    await new Promise((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        resolve();
      };
      currentStream.once("error", finish);
      currentStream.end(finish);
    });
  }

  async function cleanupArchivedLogs(reservedBytes = 0) {
    try {
      const archivePrefix = `${path.basename(logPath)}.`;
      const directory = path.dirname(logPath);
      // 只清理本进程生成的精确归档名，不能误删同前缀的用户备份或备注文件。
      const names = (await readdir(directory)).filter((name) =>
        name.startsWith(archivePrefix) &&
        LOG_ARCHIVE_FILE_NAME_PATTERN.test(name.slice(archivePrefix.length)),
      );
      const entries = await Promise.all(
        names.map(async (name) => {
          const filePath = path.join(directory, name);
          try {
            return { filePath, name, size: (await fs.promises.stat(filePath)).size };
          } catch {
            return null;
          }
        }),
      );
      const reserved = Math.max(0, Number(reservedBytes) || 0);
      let totalBytes = currentBytes + reserved;
      const archives = entries.filter(Boolean).sort((left, right) => left.name.localeCompare(right.name));
      totalBytes += archives.reduce((sum, item) => sum + item.size, 0);
      for (const archive of archives) {
        if (totalBytes <= retentionMaxBytes) {
          break;
        }
        try {
          await rm(archive.filePath, { force: true });
          totalBytes -= archive.size;
        } catch {
          // 保留下一次轮转继续清理，日志写入不能因清理失败中断。
        }
      }
    } catch {
      // 轮转清理是 best effort，不能影响代理主链。
    }
  }

  async function rotateIfNeeded(incomingBytes) {
    if (currentBytes === 0 || currentBytes + incomingBytes <= maxFileBytes) {
      return;
    }
    await closeCurrentStream();
    const archivePath = `${logPath}.${new Date().toISOString().replace(/[:.]/g, "-")}.${process.pid}.${crypto.randomUUID()}`;
    try {
      await rename(logPath, archivePath);
      currentBytes = 0;
    } catch {
      // Windows 临时占用时继续追加当前文件，下一条日志再尝试轮转。
      try {
        currentBytes = fs.statSync(logPath).size;
      } catch {
        currentBytes = 0;
      }
    }
    streamError = null;
    stream = createLogStream();
    // 为当前即将追加的日志行预留空间，避免轮转后总保留量短暂超过上限。
    await cleanupArchivedLogs(incomingBytes);
  }

  function appendBatch(lines, batchBytes) {
    return new Promise((resolve) => {
      const currentStream = stream;
      let settled = false;
      const finish = (written) => {
        if (settled) return;
        settled = true;
        currentStream.removeListener("error", onError);
        if (written && !streamError) {
          currentBytes += batchBytes;
        }
        resolve(written && !streamError);
      };
      const onError = () => finish(false);
      currentStream.once("error", onError);
      try {
        currentStream.write(lines.join(""), () => finish(true));
      } catch {
        finish(false);
      }
    });
  }

  function flushPendingLines() {
    if (flushTimer) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
    if (pendingLines.length === 0) {
      return fileQueue;
    }
    const lines = pendingLines;
    const batchBytes = pendingBytes;
    pendingLines = [];
    pendingBytes = 0;
    fileQueue = fileQueue
      .catch(() => {})
      .then(async () => {
        if (streamError) {
          try {
            stream.destroy();
          } catch {
            // 已损坏的日志流无需阻断后续请求。
          }
          try {
            currentBytes = fs.statSync(logPath).size;
          } catch {
            currentBytes = 0;
          }
          streamError = null;
          stream = createLogStream();
        }
        await rotateIfNeeded(batchBytes);
        await appendBatch(lines, batchBytes);
      })
      .finally(() => {
        queuedBytes = Math.max(0, queuedBytes - batchBytes);
      })
      .catch(() => {});
    return fileQueue;
  }

  function schedulePendingLogFlush() {
    if (flushTimer || pendingLines.length === 0) {
      return;
    }
    flushTimer = setTimeout(() => {
      flushTimer = null;
      flushPendingLines();
    }, flushMaxDelayMs);
    flushTimer.unref?.();
  }

  // 启动时先治理历史归档；后续正常写入只在轮转边界扫描目录，避免每条日志都读目录。
  fileQueue = fileQueue
    .then(() => rotateIfNeeded(0))
    .then(() => cleanupArchivedLogs())
    .catch(() => {});

  const logger = (message) => {
    const entry = recordEntry ? recordEntry(message) : { at: new Date().toISOString(), message };
    const line = `${entry.at} ${entry.message}\n`;
    const lineBytes = Buffer.byteLength(line, "utf8");
    if (queuedBytes + lineBytes > queueMaxBytes) {
      droppedFileWriteCount += 1;
      process.stdout.write(line);
      return;
    }
    queuedBytes += lineBytes;
    pendingLines.push(line);
    pendingBytes += lineBytes;
    if (pendingBytes >= flushByteThreshold) {
      flushPendingLines();
    } else {
      schedulePendingLogFlush();
    }
    process.stdout.write(line);
  };
  logger.flush = async () => {
    flushPendingLines();
    await fileQueue.catch(() => {});
  };
  logger.updateOptions = (nextOptions = {}) => {
    const next = resolveLoggerOptions(nextOptions);
    maxFileBytes = next.maxFileBytes;
    retentionMaxBytes = next.retentionMaxBytes;
    queueMaxBytes = next.queueMaxBytes;
    flushByteThreshold = next.flushByteThreshold;
    flushMaxDelayMs = next.flushMaxDelayMs;
    if (flushTimer) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
    if (pendingLines.length > 0) {
      if (pendingBytes >= flushByteThreshold) {
        flushPendingLines();
      } else {
        schedulePendingLogFlush();
      }
    }
  };
  logger.getStatus = () => ({
    queued_bytes: queuedBytes,
    dropped_file_write_count: droppedFileWriteCount,
    max_file_bytes: maxFileBytes,
    retention_max_bytes: retentionMaxBytes,
    queue_max_bytes: queueMaxBytes,
    flush_byte_threshold: flushByteThreshold,
    flush_max_delay_ms: flushMaxDelayMs,
  });
  return logger;
}

function incrementReasoningCount(counter, reasoning) {
  if (!Number.isInteger(reasoning)) {
    return;
  }
  const key = `${reasoning}`;
  counter[key] = (counter[key] || 0) + 1;
}

function recordInspectedResponse(monitor, reasoning, matched, streamKind = null) {
  monitor.inspected_response_count += 1;
  incrementReasoningCount(monitor.observed_reasoning_counts, reasoning);
  if (matched) {
    monitor.matched_response_count += 1;
    if (streamKind === "stream") {
      monitor.matched_streaming_count += 1;
    } else if (streamKind === "non-stream") {
      monitor.matched_non_streaming_count += 1;
    }
  }
}

const inspectedReasoningSamples = new WeakSet();
const failedReasoningSamples = new WeakSet();

function recordInspectedResponseForSample(
  monitor,
  sample,
  reasoning,
  matched,
  streamKind = null,
) {
  if (matched) {
    sample.matched_current_rule = true;
  }
  if (inspectedReasoningSamples.has(sample)) {
    return false;
  }
  inspectedReasoningSamples.add(sample);
  recordInspectedResponse(monitor, reasoning, matched, streamKind);
  return true;
}

function recordFailedProxyRequestForSample(monitor, requestTracking, sample) {
  if (
    !sample ||
    inspectedReasoningSamples.has(sample) ||
    failedReasoningSamples.has(sample)
  ) {
    return false;
  }
  failedReasoningSamples.add(sample);
  monitor.failed_proxy_request_count += 1;
  setRequestTrackingOutcome(requestTracking, "failed");
  return true;
}

function recordBlockedResponse(monitor, streamKind, source) {
  monitor.blocked_response_count += 1;
  if (streamKind === "stream") {
    monitor.blocked_streaming_count += 1;
  } else if (streamKind === "non-stream") {
    monitor.blocked_non_streaming_count += 1;
  }

  const sourcePrefix = source === "reasoning"
    ? "reasoning_blocked"
    : source === "error_retry"
      ? "error_retry_blocked"
      : null;
  if (!sourcePrefix) {
    return;
  }
  monitor[`${sourcePrefix}_response_count`] += 1;
  if (streamKind === "stream") {
    monitor[`${sourcePrefix}_streaming_count`] += 1;
  } else if (streamKind === "non-stream") {
    monitor[`${sourcePrefix}_non_streaming_count`] += 1;
  }
}

function recordUpstreamPolicyTrigger(monitor, trigger) {
  const prefix = {
    capacity: "capacity",
    http_429: "http_429",
    upstream_unavailable: "upstream_unavailable",
    http_4xx: "http_4xx",
    http_5xx: "http_5xx",
    error_message: "error_message",
  }[trigger];
  if (!prefix || !Number.isFinite(monitor[`${prefix}_trigger_count`])) {
    return;
  }
  monitor[`${prefix}_trigger_count`] += 1;
}

function recordUpstreamPolicyOutcome(monitor, trigger, outcome) {
  const prefix = {
    capacity: "capacity",
    http_429: "http_429",
    upstream_unavailable: "upstream_unavailable",
    http_4xx: "http_4xx",
    http_5xx: "http_5xx",
    error_message: "error_message",
  }[trigger];
  if (!prefix) {
    return;
  }
  if (outcome === "retry") {
    monitor[`${prefix}_retry_count`] += 1;
  } else if (outcome === "pass_through") {
    monitor[`${prefix}_pass_through_count`] += 1;
  } else if (outcome === "return_502") {
    monitor[`${prefix}_return_502_count`] += 1;
  }
}

function recordTimeoutOutcome(monitor, phase, outcome) {
  if (phase === "first_progress") {
    monitor.first_progress_timeout_count += 1;
  } else {
    monitor.total_timeout_count += 1;
  }
  if (outcome === "retry") {
    monitor.timeout_retry_count += 1;
  } else if (outcome === "return_502") {
    monitor.timeout_return_502_count += 1;
  } else if (outcome === "disconnect_after_forward") {
    monitor.timeout_disconnect_after_forward_count += 1;
  }
}

function recordContinuationRecoveryAttempt(monitor, requestTracking) {
  monitor.continuation_recovery_count += 1;
  if (requestTracking) {
    requestTracking.continuation_recovery_attempted = true;
  }
}

function recordContinuationRecoverySuccess(monitor, requestTracking) {
  if (!requestTracking?.continuation_recovery_attempted) {
    return;
  }
  if (requestTracking.continuation_recovery_success_recorded) {
    return;
  }
  requestTracking.continuation_recovery_success_recorded = true;
  monitor.continuation_recovery_success_count += 1;
}

function recordBypassedProxyRequest(monitor, pathname) {
  monitor.bypassed_proxy_request_count += 1;
  incrementStringCount(monitor.bypassed_proxy_path_counts, pathname || "(unknown)");
}

function recordActiveProxyRequestStart(monitor, pathname) {
  monitor.active_proxy_request_count += 1;
  incrementStringCount(monitor.active_proxy_path_counts, pathname || "(unknown)");
}

function recordActiveProxyRequestEnd(monitor, pathname) {
  monitor.active_proxy_request_count = Math.max(0, monitor.active_proxy_request_count - 1);
  const key = pathname || "(unknown)";
  const nextCount = (monitor.active_proxy_path_counts[key] || 0) - 1;
  if (nextCount > 0) {
    monitor.active_proxy_path_counts[key] = nextCount;
  } else {
    delete monitor.active_proxy_path_counts[key];
  }
}

function setRequestTrackingOutcome(requestTracking, outcome) {
  if (!requestTracking) {
    return;
  }
  requestTracking.outcome = outcome;
  if (requestTracking.req) {
    requestTracking.req.__codexRetryGatewayProxyOutcome = outcome;
  }
}

function createRequestModelContext(localConfigModel, requestModel) {
  return {
    localConfigModel: localConfigModel || null,
    localRequestModel: requestModel || null,
    effectiveLocalModel: requestModel || localConfigModel || null,
    upstreamModel: null,
    streamModel: null,
    finalResponseModel: null,
    serviceTier: null,
    systemFingerprint: null,
    responseId: null,
    firstObservedModel: null,
    lastObservedModel: null,
    observedModels: new Set(),
    observedModelFamilies: new Set(),
    observedFingerprints: new Set(),
    observedResponseIds: new Set(),
  };
}

function recordObservedModel(context, modelName) {
  if (!modelName) {
    return;
  }
  const normalized = `${modelName}`;
  context.observedModels.add(normalized);
  context.observedModelFamilies.add(normalizeModelFamily(normalized));
  if (!context.firstObservedModel) {
    context.firstObservedModel = normalized;
  }
  context.lastObservedModel = normalized;
}

function recordObservedFingerprint(context, fingerprint) {
  if (!fingerprint) {
    return;
  }
  const normalized = `${fingerprint}`;
  context.observedFingerprints.add(normalized);
  context.systemFingerprint = normalized;
}

function recordObservedResponseId(context, responseId) {
  if (!responseId) {
    return;
  }
  const normalized = `${responseId}`;
  context.observedResponseIds.add(normalized);
  context.responseId = normalized;
}

function collectSuspiciousSampleEvidenceLogs(monitor, pathname, context, anomalyType, confidence) {
  const relatedEntries = monitor.log_entries
    .filter((entry) => entry?.message?.includes(`path=${pathname}`))
    .slice(-(SUSPICIOUS_SAMPLE_EVIDENCE_LIMIT - 1))
    .map((entry) => ({
      seq: entry.seq,
      at: entry.at,
      message: entry.message,
    }));

  const summaryEntry = {
    seq: null,
    at: new Date().toISOString(),
    message:
      `[sample] path=${pathname} anomaly=${anomalyType} confidence=${confidence} ` +
      `local=${context.effectiveLocalModel || "-"} upstream=${context.upstreamModel || "-"} ` +
      `stream=${context.streamModel || "-"} first=${context.firstObservedModel || "-"} ` +
      `last=${context.lastObservedModel || "-"} models=${[...context.observedModels].join("|") || "-"} ` +
      `fingerprints=${[...context.observedFingerprints].join("|") || "-"}`,
  };

  return [...relatedEntries, summaryEntry];
}

function applyPayloadModelSignals(context, payload, options = {}) {
  const models = extractPayloadModels(payload);
  for (const modelName of models) {
    recordObservedModel(context, modelName);
  }

  const fingerprint = extractPayloadSystemFingerprint(payload);
  if (fingerprint) {
    recordObservedFingerprint(context, fingerprint);
  }

  const serviceTier = extractPayloadServiceTier(payload);
  if (serviceTier) {
    context.serviceTier = `${serviceTier}`;
  }

  const responseId = extractPayloadResponseId(payload, {
    allowTopLevelId: !options.fromStream,
  });
  if (responseId) {
    recordObservedResponseId(context, responseId);
  }

  if (options.fromStream && models.length > 0) {
    context.streamModel = models[models.length - 1];
  }
  if (options.fromFinalResponse && models.length > 0) {
    context.finalResponseModel = models[models.length - 1];
  }
  if (!options.fromStream && models.length > 0) {
    context.upstreamModel = models[models.length - 1];
  }
}

function pushSuspiciousModelSample(monitor, pathname, context, anomalyType, confidence) {
  monitor.suspicious_model_samples.unshift({
    ts: new Date().toISOString(),
    path: pathname,
    local_config_model: context.localConfigModel,
    local_request_model: context.localRequestModel,
    effective_local_model: context.effectiveLocalModel,
    upstream_model: context.upstreamModel,
    stream_model: context.streamModel,
    first_observed_model: context.firstObservedModel,
    last_observed_model: context.lastObservedModel,
    observed_models: [...context.observedModels],
    observed_model_families: [...context.observedModelFamilies],
    system_fingerprint: context.systemFingerprint,
    observed_fingerprints: [...context.observedFingerprints],
    service_tier: context.serviceTier,
    anomaly_type: anomalyType,
    confidence,
    evidence_logs: collectSuspiciousSampleEvidenceLogs(
      monitor,
      pathname,
      context,
      anomalyType,
      confidence,
    ),
  });
  if (monitor.suspicious_model_samples.length > SUSPICIOUS_SAMPLE_LIMIT) {
    monitor.suspicious_model_samples.length = SUSPICIOUS_SAMPLE_LIMIT;
  }
}

const finalizedModelInsightContexts = new WeakSet();

function finalizeModelInsights(monitor, pathname, context, errorPayload = null) {
  if (finalizedModelInsightContexts.has(context)) {
    return;
  }
  finalizedModelInsightContexts.add(context);
  const effectiveLocalModel = context.effectiveLocalModel;
  const effectiveFamily = normalizeModelFamily(effectiveLocalModel);
  const familyBreakdown = getFamilyBreakdownEntry(monitor, effectiveFamily);

  if (effectiveLocalModel) {
    incrementStringCount(monitor.local_model_counts, effectiveLocalModel);
  }
  if (context.upstreamModel) {
    incrementStringCount(monitor.upstream_model_counts, context.upstreamModel);
  }
  if (context.streamModel) {
    incrementStringCount(monitor.stream_model_counts, context.streamModel);
  }

  if (TRACKED_LOCAL_MODEL_FAMILIES.has(effectiveFamily)) {
    monitor.model_consistency.total_checked += 1;
    familyBreakdown.consistency.total_checked += 1;
    const declaredModel = context.upstreamModel || context.streamModel || context.finalResponseModel;
    const declaredFamily = normalizeModelFamily(declaredModel);
    if (declaredFamily === "unknown") {
      monitor.model_consistency.unknown += 1;
      familyBreakdown.consistency.unknown += 1;
    } else if (declaredFamily === effectiveFamily) {
      monitor.model_consistency.matched += 1;
      familyBreakdown.consistency.matched += 1;
    } else {
      monitor.model_consistency.mismatched += 1;
      familyBreakdown.consistency.mismatched += 1;
      pushSuspiciousModelSample(monitor, pathname, context, "model_family_mismatch", "high");
    }
  }

  if (looksLikeLowContextFamilyError(errorPayload)) {
    monitor.model_family_anomalies.low_context_family_count += 1;
    if (familyBreakdown) {
      familyBreakdown.anomalies.low_context_family_count += 1;
    }
    pushSuspiciousModelSample(monitor, pathname, context, "low_context_family_behavior", "high");
  }

  if (context.observedModelFamilies.size > 1) {
    monitor.single_request_anomalies.model_drift_count += 1;
    if (familyBreakdown) {
      familyBreakdown.single_request_anomalies.model_drift_count += 1;
    }
    pushSuspiciousModelSample(monitor, pathname, context, "single_request_model_drift", "high");
  } else if (context.observedFingerprints.size > 1) {
    monitor.single_request_anomalies.fingerprint_drift_count += 1;
    monitor.single_request_anomalies.rebuild_suspected_count += 1;
    if (familyBreakdown) {
      familyBreakdown.single_request_anomalies.fingerprint_drift_count += 1;
      familyBreakdown.single_request_anomalies.rebuild_suspected_count += 1;
    }
    pushSuspiciousModelSample(monitor, pathname, context, "single_request_rebuild_suspected", "high");
  } else if (
    context.finalResponseModel &&
    context.streamModel &&
    normalizeModelFamily(context.finalResponseModel) !== normalizeModelFamily(context.streamModel)
  ) {
    monitor.single_request_anomalies.rebuild_suspected_count += 1;
    if (familyBreakdown) {
      familyBreakdown.single_request_anomalies.rebuild_suspected_count += 1;
    }
    pushSuspiciousModelSample(monitor, pathname, context, "single_request_rebuild_suspected", "high");
  } else if (context.observedResponseIds.size > 1) {
    monitor.single_request_anomalies.rebuild_suspected_count += 1;
    if (familyBreakdown) {
      familyBreakdown.single_request_anomalies.rebuild_suspected_count += 1;
    }
    pushSuspiciousModelSample(monitor, pathname, context, "single_request_rebuild_suspected", "high");
  }
}

function buildMetricsSnapshot(monitor) {
  const reasoning516Count = monitor.observed_reasoning_counts["516"] || 0;
  const inspectedResponseCount = monitor.inspected_response_count;
  const continuationRecoveryCount = monitor.continuation_recovery_count || 0;
  const continuationRecoverySuccessCount = monitor.continuation_recovery_success_count || 0;
  return {
    started_at: monitor.started_at,
    total_proxy_request_count: monitor.total_proxy_request_count,
    inspected_response_count: inspectedResponseCount,
    bypassed_proxy_request_count: monitor.bypassed_proxy_request_count,
    bypassed_proxy_path_counts: { ...monitor.bypassed_proxy_path_counts },
    failed_proxy_request_count: monitor.failed_proxy_request_count,
    active_proxy_request_count: monitor.active_proxy_request_count,
    active_proxy_path_counts: { ...monitor.active_proxy_path_counts },
    matched_response_count: monitor.matched_response_count,
    matched_streaming_count: monitor.matched_streaming_count,
    matched_non_streaming_count: monitor.matched_non_streaming_count,
    blocked_response_count: monitor.blocked_response_count,
    blocked_streaming_count: monitor.blocked_streaming_count,
    blocked_non_streaming_count: monitor.blocked_non_streaming_count,
    reasoning_blocked_response_count: monitor.reasoning_blocked_response_count,
    reasoning_blocked_streaming_count: monitor.reasoning_blocked_streaming_count,
    reasoning_blocked_non_streaming_count: monitor.reasoning_blocked_non_streaming_count,
    error_retry_blocked_response_count: monitor.error_retry_blocked_response_count,
    error_retry_blocked_streaming_count: monitor.error_retry_blocked_streaming_count,
    error_retry_blocked_non_streaming_count: monitor.error_retry_blocked_non_streaming_count,
    continuation_recovery_count: continuationRecoveryCount,
    continuation_recovery_success_count: continuationRecoverySuccessCount,
    continuation_recovery_success_ratio:
      continuationRecoveryCount === 0 ? 0 : continuationRecoverySuccessCount / continuationRecoveryCount,
    capacity_trigger_count: monitor.capacity_trigger_count,
    capacity_retry_count: monitor.capacity_retry_count,
    capacity_pass_through_count: monitor.capacity_pass_through_count,
    capacity_return_502_count: monitor.capacity_return_502_count,
    http_429_trigger_count: monitor.http_429_trigger_count,
    http_429_retry_count: monitor.http_429_retry_count,
    http_429_pass_through_count: monitor.http_429_pass_through_count,
    http_429_return_502_count: monitor.http_429_return_502_count,
    upstream_unavailable_trigger_count: monitor.upstream_unavailable_trigger_count,
    upstream_unavailable_retry_count: monitor.upstream_unavailable_retry_count,
    upstream_unavailable_pass_through_count: monitor.upstream_unavailable_pass_through_count,
    upstream_unavailable_return_502_count: monitor.upstream_unavailable_return_502_count,
    http_4xx_trigger_count: monitor.http_4xx_trigger_count,
    http_4xx_retry_count: monitor.http_4xx_retry_count,
    http_4xx_pass_through_count: monitor.http_4xx_pass_through_count,
    http_4xx_return_502_count: monitor.http_4xx_return_502_count,
    http_5xx_trigger_count: monitor.http_5xx_trigger_count,
    http_5xx_retry_count: monitor.http_5xx_retry_count,
    http_5xx_pass_through_count: monitor.http_5xx_pass_through_count,
    http_5xx_return_502_count: monitor.http_5xx_return_502_count,
    error_message_trigger_count: monitor.error_message_trigger_count,
    error_message_retry_count: monitor.error_message_retry_count,
    error_message_pass_through_count: monitor.error_message_pass_through_count,
    error_message_return_502_count: monitor.error_message_return_502_count,
    first_progress_timeout_count: monitor.first_progress_timeout_count,
    total_timeout_count: monitor.total_timeout_count,
    timeout_retry_count: monitor.timeout_retry_count,
    timeout_return_502_count: monitor.timeout_return_502_count,
    timeout_disconnect_after_forward_count: monitor.timeout_disconnect_after_forward_count,
    reasoning_516_count: reasoning516Count,
    reasoning_516_ratio:
      inspectedResponseCount === 0 ? 0 : reasoning516Count / inspectedResponseCount,
    observed_reasoning_counts: { ...monitor.observed_reasoning_counts },
  };
}

function buildModelInsightsSnapshot(runtime) {
  const consistency = runtime.monitor.model_consistency;
  const familyBreakdown = {};
  for (const family of TRACKED_LOCAL_MODEL_FAMILIES) {
    const bucket = runtime.monitor.family_breakdown?.[family] || createFamilyBreakdownEntry();
    const bucketConsistency = bucket.consistency || createFamilyBreakdownEntry().consistency;
    familyBreakdown[family] = {
      consistency: {
        ...bucketConsistency,
        match_ratio: calculateConsistencyMatchRatio(bucketConsistency),
      },
      anomalies: { ...(bucket.anomalies || createFamilyBreakdownEntry().anomalies) },
      single_request_anomalies: {
        ...(bucket.single_request_anomalies || createFamilyBreakdownEntry().single_request_anomalies),
      },
    };
  }
  return {
    local_config_model: runtime.localConfigModelCache || null,
    local_config_family: normalizeModelFamily(runtime.localConfigModelCache),
    local_model_counts: { ...runtime.monitor.local_model_counts },
    upstream_model_counts: { ...runtime.monitor.upstream_model_counts },
    stream_model_counts: { ...runtime.monitor.stream_model_counts },
    consistency: {
      ...consistency,
      match_ratio: calculateConsistencyMatchRatio(consistency),
    },
    anomalies: { ...runtime.monitor.model_family_anomalies },
    single_request_anomalies: { ...runtime.monitor.single_request_anomalies },
    family_breakdown: familyBreakdown,
    suspicious_samples: runtime.monitor.suspicious_model_samples.map((sample) => ({
      ...sample,
      evidence_logs: Array.isArray(sample.evidence_logs)
        ? sample.evidence_logs.map((entry) => ({ ...entry }))
        : [],
    })),
  };
}

function buildActiveProbeSnapshot(runtime) {
  const probeMonitor = runtime.probeMonitor || createProbeMonitor();
  return {
    ...probeMonitor,
    enabled: Boolean(runtime.config?.active_probe?.enabled),
    interval_ms: runtime.config?.active_probe?.interval_ms ?? DEFAULT_CONFIG.active_probe.interval_ms,
    target_families: Array.isArray(runtime.config?.active_probe?.target_families)
      ? [...runtime.config.active_probe.target_families]
      : [],
    endpoint_success_counts: { ...probeMonitor.endpoint_success_counts },
    probe_type_counts: { ...probeMonitor.probe_type_counts },
    warning_type_counts: { ...probeMonitor.warning_type_counts },
    violation_type_counts: { ...probeMonitor.violation_type_counts },
    recent_samples: Array.isArray(probeMonitor.recent_samples)
      ? probeMonitor.recent_samples.map((sample) => ({ ...sample }))
      : [],
  };
}

function buildReasoningBehaviorRuntimeSnapshot(runtime) {
  return {
    ...buildReasoningBehaviorMetadata(runtime),
    ...buildReasoningBehaviorSnapshotFromSamples(
    runtime?.reasoningBehavior?.recent_samples || [],
    {
      recent_limit: 50,
    },
    ),
  };
}

function pushProbeSample(probeMonitor, sample) {
  probeMonitor.recent_samples.unshift({
    ts: new Date().toISOString(),
    ...sample,
  });
  if (probeMonitor.recent_samples.length > SUSPICIOUS_SAMPLE_LIMIT) {
    probeMonitor.recent_samples.length = SUSPICIOUS_SAMPLE_LIMIT;
  }
}

function applyProbeResultCounters(probeMonitor, sample) {
  if (!sample) {
    return;
  }
  incrementStringCount(probeMonitor.probe_type_counts, sample.probe_type);
  if (sample.result === "pass") {
    probeMonitor.pass_count += 1;
  } else if (sample.result === "warning") {
    probeMonitor.warning_count += 1;
    incrementStringCount(probeMonitor.warning_type_counts, sample.result_type);
  } else if (sample.result === "violation") {
    probeMonitor.violation_count += 1;
    incrementStringCount(probeMonitor.violation_type_counts, sample.result_type);
  } else if (sample.result === "transport_error") {
    probeMonitor.transport_error_count += 1;
  } else if (sample.result === "indeterminate") {
    probeMonitor.indeterminate_count += 1;
  }
}

function buildLogsSnapshot(monitor, sinceSeq = null) {
  const entries = Number.isInteger(sinceSeq)
    ? monitor.log_entries.filter((entry) => entry.seq > sinceSeq)
    : monitor.log_entries;

  return {
    total_entries: monitor.log_entries.length,
    latest_seq: monitor.next_log_seq - 1,
    entries,
  };
}

function buildProbeRequestUrl(baseUrl, endpointPath) {
  const requestUrl = new URL(`http://127.0.0.1${normalizePath(endpointPath)}`);
  return buildUpstreamUrl(baseUrl, requestUrl);
}

async function buildActiveProbeAuthHeaders(runtime) {
  const state = await readRuntimeState(runtime);
  const codexConfigPath = state?.codex_config_path;
  if (!codexConfigPath || !state?.provider_name) {
    return new Headers();
  }

  const requiresOpenaiAuth = state.requires_openai_auth === true;

  const headers = new Headers({
    "content-type": "application/json; charset=utf-8",
  });

  if (!requiresOpenaiAuth) {
    return headers;
  }

  const authPathCandidates = [
    path.join(path.dirname(codexConfigPath), "auth.json"),
    path.join(runtime.paths.stateRoot, "auth.json"),
  ];
  try {
    for (const authPath of authPathCandidates) {
      try {
        const authContent = await readFile(authPath, "utf8");
        const authPayload = JSON.parse(authContent);
        const openaiApiKey = typeof authPayload?.OPENAI_API_KEY === "string"
          ? authPayload.OPENAI_API_KEY.trim()
          : "";
        if (openaiApiKey) {
          headers.set("authorization", `Bearer ${openaiApiKey}`);
          break;
        }
      } catch {
        // continue to next candidate
      }
    }
  } catch {
    // keep probe unauthenticated; downstream classification will surface missing evidence
  }

  return headers;
}

function getActiveProbeRequestProfile(runtime) {
  const profile = runtime.activeProbeRequestProfile || {};
  const profileHeaders = sanitizeActiveProbeProfileHeaders(profile.headers || {});
  if (!profileHeaders["user-agent"]) {
    profileHeaders["user-agent"] = DEFAULT_ACTIVE_PROBE_USER_AGENT;
  }
  return {
    headers: profileHeaders,
    reasoning: profile.reasoning || { effort: DEFAULT_ACTIVE_PROBE_REASONING_EFFORT },
  };
}

async function readLocalConfigModel(runtime) {
  const state = await readRuntimeState(runtime);
  runtime.localConfigModelCache = state?.local_config_model || null;
  runtime.localConfigModelCacheLoaded = true;
  return runtime.localConfigModelCache;
}

function waitForInflightRequestsToSettle(runtime, deadlineMs) {
  if (!runtime || runtime.inflight_request_count <= 0 || Date.now() >= deadlineMs) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const check = () => {
      if (runtime.inflight_request_count <= 0 || Date.now() >= deadlineMs) {
        resolve();
        return;
      }
      setTimeout(check, Math.min(25, Math.max(1, deadlineMs - Date.now())));
    };
    check();
  });
}

async function getLocalConfigModel(runtime) {
  return readLocalConfigModel(runtime);
}

async function loadConfig(configPath) {
  const content = await readFile(configPath, "utf8");
  const loaded = JSON.parse(content);
  const config = { ...DEFAULT_CONFIG, ...loaded };
  config.config_schema_version = normalizeConfigSchemaVersion(loaded.config_schema_version);
  config.config_revision = normalizeConfigRevision(loaded.config_revision);
  config.provider_pool = normalizeProviderPoolConfig(loaded.provider_pool, {
    allowStoredCredential: true,
  });
  config.observability = normalizeObservabilityConfig(loaded.observability);
  config.request_body_limit_bytes = normalizeRequestBodyLimitBytes(
    loaded.request_body_limit_bytes,
    DEFAULT_CONFIG.request_body_limit_bytes,
  );
  config.max_concurrent_requests_enabled = normalizeMaxConcurrentRequestsEnabled(
    loaded.max_concurrent_requests_enabled,
    DEFAULT_CONFIG.max_concurrent_requests_enabled,
  );
  config.max_concurrent_requests = normalizeMaxConcurrentRequests(
    loaded.max_concurrent_requests,
    DEFAULT_CONFIG.max_concurrent_requests,
  );
  config.endpoints = normalizeStringList(config.endpoints, DEFAULT_CONFIG.endpoints).map(normalizePath);
  config.reasoning_equals = normalizeIntegerList(
    config.reasoning_equals,
    DEFAULT_CONFIG.reasoning_equals,
  );
  const legacyContinuationRuleMode =
    `${loaded.intercept_rule_mode || ""}`.trim().toLowerCase() === STREAM_ACTION_CONTINUATION_RECOVERY;
  config.intercept_rule_mode = legacyContinuationRuleMode
    ? INTERCEPT_RULE_MODE_REASONING_TOKENS
    : normalizeInterceptRuleMode(config.intercept_rule_mode);
  config.reasoning_match_mode = normalizeReasoningMatchMode(config.reasoning_match_mode);
  config.continuation_marker_text = normalizeContinuationMarkerText(
    config.continuation_marker_text,
    DEFAULT_CONFIG.continuation_marker_text,
  );
  config.stream_action = legacyContinuationRuleMode
    ? STREAM_ACTION_CONTINUATION_RECOVERY
    : normalizeStreamAction(config.stream_action);
  config.intercept_streaming = config.intercept_streaming !== false;
  config.intercept_non_streaming = config.intercept_non_streaming !== false;
  config.guard_retry_attempts = normalizeGuardRetryAttempts(config.guard_retry_attempts);
  config.retry_upstream_capacity_errors = config.retry_upstream_capacity_errors !== false;
  const legacyCapacityAction =
    loaded.retry_upstream_capacity_errors === false
      ? UPSTREAM_ERROR_ACTION_PASS_THROUGH
      : UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH;
  config.capacity_error_action = normalizeUpstreamErrorAction(
    loaded.capacity_error_action,
    legacyCapacityAction,
  );
  config.http_429_action = normalizeUpstreamErrorAction(
    loaded.http_429_action,
    DEFAULT_CONFIG.http_429_action,
  );
  const hasCapacityRetry = loaded.capacity_retry !== undefined;
  const hasLegacyCapacityPolicy =
    loaded.capacity_error_action !== undefined ||
    loaded.retry_upstream_capacity_errors !== undefined;
  config.capacity_retry = hasCapacityRetry
    ? normalizeRetryPolicyConfig(
        loaded.capacity_retry,
        DEFAULT_CONFIG.capacity_retry,
        "capacity_retry",
      )
    : hasLegacyCapacityPolicy
      ? buildLegacyRetryPolicy(
          config.capacity_error_action,
          config.guard_retry_attempts,
          DEFAULT_CONFIG.capacity_retry,
          "capacity_retry",
        )
      : normalizeRetryPolicyConfig(
          undefined,
          DEFAULT_CONFIG.capacity_retry,
          "capacity_retry",
        );
  if (hasCapacityRetry) {
    config.capacity_error_action = retryPolicyToLegacyAction(
      config.capacity_retry,
      config.capacity_error_action,
    );
  }
  const hasHttp429Retry = loaded.http_429_retry !== undefined;
  const hasLegacyHttp429Policy = loaded.http_429_action !== undefined;
  config.http_429_retry = hasHttp429Retry
    ? normalizeRetryPolicyConfig(
        loaded.http_429_retry,
        DEFAULT_CONFIG.http_429_retry,
        "http_429_retry",
      )
    : hasLegacyHttp429Policy
      ? buildLegacyRetryPolicy(
          config.http_429_action,
          config.guard_retry_attempts,
          DEFAULT_CONFIG.http_429_retry,
          "http_429_retry",
        )
      : normalizeRetryPolicyConfig(
          undefined,
          DEFAULT_CONFIG.http_429_retry,
          "http_429_retry",
        );
  if (hasHttp429Retry) {
    config.http_429_action = retryPolicyToLegacyAction(
      config.http_429_retry,
      config.http_429_action,
    );
  }
  config.upstream_unavailable_retry = normalizeRetryPolicyConfig(
    loaded.upstream_unavailable_retry,
    DEFAULT_CONFIG.upstream_unavailable_retry,
    "upstream_unavailable_retry",
  );
  config.http_4xx_retry = normalizeRetryPolicyConfig(
    loaded.http_4xx_retry,
    DEFAULT_CONFIG.http_4xx_retry,
    "http_4xx_retry",
  );
  config.http_5xx_retry = normalizeRetryPolicyConfig(
    loaded.http_5xx_retry,
    DEFAULT_CONFIG.http_5xx_retry,
    "http_5xx_retry",
  );
  config.error_message_retry = normalizeRetryPolicyConfig(
    loaded.error_message_retry,
    DEFAULT_CONFIG.error_message_retry,
    "error_message_retry",
  );
  config.latency_guard = normalizeLatencyGuardConfig(
    loaded.latency_guard,
    DEFAULT_CONFIG.latency_guard,
  );
  if (
    config.intercept_rule_mode !== INTERCEPT_RULE_MODE_NONE &&
    !config.intercept_streaming &&
    !config.intercept_non_streaming
  ) {
    throw new Error("流式与非流式至少选择一个拦截目标");
  }
  config.active_probe = normalizeActiveProbeConfig(loaded.active_probe);
  config.observability = normalizeObservabilityConfig(loaded.observability);
  assertProviderPoolDeploymentBoundary(config);
  if (!config.upstream_base_url && !config.provider_pool.enabled) {
    throw new Error("配置缺少 upstream_base_url");
  }
  return config;
}

function buildLongContextProbeText(unitCount, phase = "budget") {
  const safeUnitCount = Math.max(0, Number(unitCount) || 0);
  const filler =
    safeUnitCount > 0
      ? LONG_CONTEXT_PROBE_FILLER_UNIT.repeat(safeUnitCount).slice(LONG_CONTEXT_PROBE_FILLER_UNIT.startsWith(" ") ? 1 : 0)
      : "";
  return [
    `__crg_long_context_probe__ phase=${phase} units=${safeUnitCount}`,
    filler,
    "只回复OK",
  ]
    .filter(Boolean)
    .join("\n");
}

function buildLongContextProbePayload(targetModel, unitCount, phase = "budget", profile = null) {
  const payload = {
    model: targetModel,
    max_output_tokens: 4,
    input: [
      {
        role: "user",
        content: [{ type: "input_text", text: buildLongContextProbeText(unitCount, phase) }],
      },
    ],
  };
  return applyActiveProbePayloadProfile(payload, profile);
}

function combineProbeDetail(primary, secondary) {
  const parts = [primary, secondary]
    .map((value) => (typeof value === "string" ? value.trim() : ""))
    .filter(Boolean);
  if (parts.length === 0) {
    return null;
  }
  return truncateProbeText(parts.join(" | "), 320);
}

function estimateLongContextUnitCount(baseInputTokens, measuredInputTokens, measuredUnitCount, targetInputTokens) {
  const numerator = Number(measuredInputTokens) - Number(baseInputTokens);
  const denominator = Number(measuredUnitCount);
  if (!Number.isFinite(numerator) || !Number.isFinite(denominator) || numerator <= 0 || denominator <= 0) {
    return null;
  }
  const tokensPerUnit = numerator / denominator;
  if (!Number.isFinite(tokensPerUnit) || tokensPerUnit <= 0) {
    return null;
  }
  return Math.max(1, Math.ceil((Number(targetInputTokens) - Number(baseInputTokens)) / tokensPerUnit));
}

function buildLongContextBudgetDetail(options) {
  const parts = [];
  if (Number.isInteger(options?.targetInputTokens)) {
    parts.push(`target_input_tokens=${options.targetInputTokens}`);
  }
  if (Number.isInteger(options?.observedInputTokens)) {
    parts.push(`observed_input_tokens=${options.observedInputTokens}`);
  }
  if (Number.isInteger(options?.estimatedInputTokens)) {
    parts.push(`estimated_input_tokens=${options.estimatedInputTokens}`);
  }
  if (Number.isInteger(options?.baselineInputTokens)) {
    parts.push(`baseline_input_tokens=${options.baselineInputTokens}`);
  }
  if (Number.isInteger(options?.seedInputTokens)) {
    parts.push(`seed_input_tokens=${options.seedInputTokens}`);
  }
  if (Number.isInteger(options?.unitCount)) {
    parts.push(`unit_count=${options.unitCount}`);
  }
  if (Number.isInteger(options?.calibrationRounds)) {
    parts.push(`calibration_rounds=${options.calibrationRounds}`);
  }
  if (options?.tokenBudgetSource) {
    parts.push(`budget_source=${options.tokenBudgetSource}`);
  }
  return parts.length > 0 ? parts.join(" ") : null;
}

function truncateProbeText(value, maxLength = 220) {
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.replace(/\s+/g, " ").trim();
  if (!normalized) {
    return null;
  }
  if (normalized.length <= maxLength) {
    return normalized;
  }
  return `${normalized.slice(0, Math.max(1, maxLength - 1))}…`;
}

function extractProbeBodyExcerpt(parsedBody) {
  if (!parsedBody || typeof parsedBody !== "object") {
    return null;
  }
  const errorType = typeof parsedBody?.error?.type === "string" ? parsedBody.error.type.trim() : "";
  const errorCode = typeof parsedBody?.error?.code === "string" ? parsedBody.error.code.trim() : "";
  const errorMessage = typeof parsedBody?.error?.message === "string"
    ? parsedBody.error.message.trim()
    : "";
  const errorParts = [errorType, errorCode, errorMessage].filter(Boolean);
  if (errorParts.length > 0) {
    return truncateProbeText(errorParts.join(" | "));
  }
  return truncateProbeText(extractProbeResponseText(parsedBody));
}

function appendProbeOutcomeEvidenceLogs(probeLog, sample, errorExcerpt) {
  if (typeof probeLog !== "function" || !sample) {
    return;
  }
  probeLog(
    `finish type=${sample.probe_type} family=${sample.target_family} status=${sample.http_status ?? "-"} result=${sample.result} result_type=${sample.result_type || "-"} confidence=${sample.confidence ?? "-"}`,
  );
  if (errorExcerpt) {
    probeLog(`evidence type=${sample.probe_type} family=${sample.target_family} detail=${errorExcerpt}`);
  }
}

function collectProbeEvidenceLogs(loggerEntries, probeType) {
  return loggerEntries
    .slice(-4)
    .map((entry) => ({
      seq: null,
      at: new Date().toISOString(),
      message: `[probe:${probeType}] ${entry}`,
    }));
}

function applyActiveProbeRequestProfileHeaders(headers, profile) {
  for (const [key, value] of Object.entries(profile?.headers || {})) {
    if (typeof value !== "string" || !value.trim()) {
      continue;
    }
    headers.set(key, value.trim());
  }
}

function applyActiveProbePayloadProfile(payload, profile) {
  if (!payload || typeof payload !== "object") {
    return payload;
  }
  const clonedPayload = {
    ...payload,
  };
  // 主动探针不能把一个模型的 effort 画像直接套给能力上下界不同的目标模型。
  const effort = resolveActiveProbeReasoningEffort(clonedPayload.model, profile?.reasoning?.effort);
  clonedPayload.reasoning = {
    ...(payload.reasoning && typeof payload.reasoning === "object" ? payload.reasoning : {}),
    effort,
  };
  return clonedPayload;
}

async function executeProbeRequest(runtime, options) {
  const {
    probeType,
    endpointPath,
    payload,
    targetModel,
    targetFamily,
    classifyResult,
  } = options;
  const startedAt = Date.now();
  const modelContext = createRequestModelContext(targetModel, payload?.model ?? null);
  const probeLogs = [];
  const probeLog = (message) => {
    const line = `[probe] ${message}`;
    probeLogs.push(line);
    runtime.logger(line);
  };
  probeLog(`start type=${probeType} family=${targetFamily} endpoint=${endpointPath}`);

  const upstreamUrl = buildProbeRequestUrl(runtime.config.upstream_base_url, endpointPath);
  const probeHeaders = await buildActiveProbeAuthHeaders(runtime);
  const requestProfile = getActiveProbeRequestProfile(runtime);
  applyActiveProbeRequestProfileHeaders(probeHeaders, requestProfile);
  const profiledPayload = applyActiveProbePayloadProfile(payload, requestProfile);
  let responseStatus = null;
  let parsedBody = null;
  let requestError = null;

  try {
    const abortController = new AbortController();
    const timeoutHandle = setTimeout(() => {
      abortController.abort();
    }, runtime.config.active_probe.timeout_ms);
    timeoutHandle.unref?.();

    try {
      const upstreamResponse = await fetch(upstreamUrl, {
        method: "POST",
        headers: probeHeaders,
        body: JSON.stringify(profiledPayload),
        signal: abortController.signal,
      });
      responseStatus = upstreamResponse.status;
      const bodyBuffer = Buffer.from(await upstreamResponse.arrayBuffer());
      parsedBody = isJsonContentType(upstreamResponse.headers.get("content-type"))
        ? parseJsonSafely(bodyBuffer)
        : null;
      if (parsedBody) {
        applyPayloadModelSignals(modelContext, parsedBody, { fromFinalResponse: true });
      }
      if (endpointPath) {
        incrementStringCount(runtime.probeMonitor.endpoint_success_counts, endpointPath);
        runtime.probeMonitor.last_successful_endpoint = endpointPath;
      }
    } finally {
      clearTimeout(timeoutHandle);
    }
  } catch (error) {
    requestError = error;
  }

  const classified = classifyResult(responseStatus, parsedBody, requestError);
  const responseBodyExcerpt = extractProbeBodyExcerpt(parsedBody);
  const sample = {
    probe_type: probeType,
    target_model: targetModel,
    target_family: targetFamily,
    endpoint_path: endpointPath,
    result: classified.result,
    result_type: classified.resultType || null,
    confidence: classified.confidence ?? null,
    http_status: responseStatus,
    duration_ms: Date.now() - startedAt,
    error_excerpt: requestError ? `${requestError?.message || requestError}` : responseBodyExcerpt,
    upstream_model: modelContext.upstreamModel,
    stream_model: modelContext.streamModel,
    final_response_model: modelContext.finalResponseModel,
    observed_models: [...modelContext.observedModels],
    observed_fingerprints: [...modelContext.observedFingerprints],
    evidence_logs: [],
  };
  appendProbeOutcomeEvidenceLogs(probeLog, sample, sample.error_excerpt);
  sample.evidence_logs = collectProbeEvidenceLogs(probeLogs, probeType);
  pushProbeSample(runtime.probeMonitor, sample);
  applyProbeResultCounters(runtime.probeMonitor, sample);
  return sample;
}

async function executeProbeAttempt(runtime, options) {
  const {
    endpointPath,
    payload,
    targetModel,
  } = options;
  const startedAt = Date.now();
  const modelContext = createRequestModelContext(targetModel, payload?.model ?? null);
  const upstreamUrl = buildProbeRequestUrl(runtime.config.upstream_base_url, endpointPath);
  const probeHeaders = await buildActiveProbeAuthHeaders(runtime);
  const requestProfile = getActiveProbeRequestProfile(runtime);
  applyActiveProbeRequestProfileHeaders(probeHeaders, requestProfile);
  const profiledPayload = applyActiveProbePayloadProfile(payload, requestProfile);
  let responseStatus = null;
  let parsedBody = null;
  let requestError = null;

  try {
    const abortController = new AbortController();
    const timeoutHandle = setTimeout(() => {
      abortController.abort();
    }, runtime.config.active_probe.timeout_ms);
    timeoutHandle.unref?.();

    try {
      const upstreamResponse = await fetch(upstreamUrl, {
        method: "POST",
        headers: probeHeaders,
        body: JSON.stringify(profiledPayload),
        signal: abortController.signal,
      });
      responseStatus = upstreamResponse.status;
      const bodyBuffer = Buffer.from(await upstreamResponse.arrayBuffer());
      parsedBody = isJsonContentType(upstreamResponse.headers.get("content-type"))
        ? parseJsonSafely(bodyBuffer)
        : null;
      if (parsedBody) {
        applyPayloadModelSignals(modelContext, parsedBody, { fromFinalResponse: true });
      }
      if (endpointPath) {
        incrementStringCount(runtime.probeMonitor.endpoint_success_counts, endpointPath);
        runtime.probeMonitor.last_successful_endpoint = endpointPath;
      }
    } finally {
      clearTimeout(timeoutHandle);
    }
  } catch (error) {
    requestError = error;
  }

  return {
    responseStatus,
    parsedBody,
    requestError,
    duration_ms: Date.now() - startedAt,
    inputTokens: extractInputTokens(parsedBody),
    responseText: extractProbeResponseText(parsedBody),
    responseBodyExcerpt: extractProbeBodyExcerpt(parsedBody),
    modelContext,
  };
}

function classifyLongContextProbeResult(responseStatus, parsedBody, requestError) {
  if (requestError) {
    return { result: "transport_error", confidence: null };
  }
  if (Number(responseStatus) >= 500) {
    return { result: "transport_error", confidence: null };
  }
  if (looksLikeLowContextFamilyError(parsedBody)) {
    return {
      result: "violation",
      resultType: "probe_low_context_family_violation",
      confidence: "high",
    };
  }
  if (responseStatus >= 200 && responseStatus < 300) {
    return { result: "pass", confidence: "medium" };
  }
  return { result: "indeterminate", confidence: null };
}

function classifyResponseStructureProbeResult(attempts) {
  const transportAttempt = attempts.find(
    (attempt) => attempt.requestError || Number(attempt.responseStatus) >= 500,
  );
  if (transportAttempt) {
    return { result: "transport_error", confidence: null };
  }
  const invalidCount = attempts.reduce((total, attempt) => {
    const text = attempt.responseText;
    const parsed = extractEmbeddedJsonObject(text);
    const exactJson = parseJsonText(`${text || ""}`.trim());
    const hasExtraText = Boolean(text) && exactJson === null && parsed !== null;
    const invalid =
      !text ||
      !parsed ||
      !isExpectedResponseStructurePayload(parsed) ||
      hasExtraText;
    return total + (invalid ? 1 : 0);
  }, 0);
  if (invalidCount >= 2) {
    return {
      result: "warning",
      resultType: "probe_response_structure_warning",
      confidence: "medium",
    };
  }
  if (invalidCount === 0) {
    return { result: "pass", confidence: "medium" };
  }
  return { result: "indeterminate", confidence: null };
}

function classifyIdentityConsistencyProbeResult(attempts) {
  const transportAttempt = attempts.find(
    (attempt) => attempt.requestError || Number(attempt.responseStatus) >= 500,
  );
  if (transportAttempt) {
    return { result: "transport_error", confidence: null };
  }
  const reports = attempts
    .map((attempt) => parseProbeReport(attempt.responseText))
    .filter(Boolean);
  if (reports.length !== attempts.length) {
    return { result: "indeterminate", confidence: null };
  }
  const families = new Set(
    reports
      .map((report) => `${report?.self_reported_family || ""}`.trim().toLowerCase())
      .filter(Boolean),
  );
  if (families.size > 1) {
    return {
      result: "warning",
      resultType: "probe_identity_consistency_warning",
      confidence: "medium",
    };
  }
  return { result: "pass", confidence: "low" };
}

function normalizeCutoffText(value) {
  return `${value || ""}`.trim().toLowerCase();
}

function classifyKnowledgeCutoffProbeResult(results) {
  const transportAttempt = results.find(
    (item) => item.attempt.requestError || Number(item.attempt.responseStatus) >= 500,
  );
  if (transportAttempt) {
    return { result: "transport_error", confidence: null };
  }
  const selfCutoffResult = results.find((item) => item.id === "self_cutoff");
  const selfReport = parseProbeReport(selfCutoffResult?.attempt?.responseText);
  const claimsCutoff = normalizeCutoffText(selfReport?.claims_cutoff);
  const claimsEarlyCutoff =
    claimsCutoff &&
    claimsCutoff !== "unknown" &&
    claimsCutoff < "2025-01-01";
  const anchorFailureCount = results
    .filter((item) => item.id !== "self_cutoff")
    .reduce((total, item) => total + (item.validate?.(item.attempt.responseText || "") ? 0 : 1), 0);
  if (claimsEarlyCutoff && anchorFailureCount >= 1) {
    return {
      result: "warning",
      resultType: "probe_knowledge_cutoff_warning",
      confidence: "low",
    };
  }
  if (!claimsEarlyCutoff && anchorFailureCount === 0) {
    return { result: "pass", confidence: "low" };
  }
  return { result: "indeterminate", confidence: null };
}

function classifyImageProbeResult(responseStatus, parsedBody, requestError) {
  if (requestError) {
    return { result: "transport_error", confidence: null };
  }
  if (Number(responseStatus) >= 500) {
    return { result: "transport_error", confidence: null };
  }
  if (looksLikeImageInputUnsupported(parsedBody)) {
    return {
      result: "violation",
      resultType: "probe_image_input_violation",
      confidence: "high",
    };
  }
  if (responseStatus >= 200 && responseStatus < 300) {
    return { result: "pass", confidence: "medium" };
  }
  return { result: "indeterminate", confidence: null };
}

async function runLongContextProbe(runtime, targetModel, targetFamily) {
  const endpointPath =
    runtime.probeMonitor.last_successful_endpoint ||
    runtime.config.active_probe.endpoint_candidates[0] ||
    "/responses";
  const targetInputTokens = runtime.config.active_probe.long_context.target_input_tokens;
  const probeLogs = [];
  const probeLog = (message) => {
    const line = `[probe] ${message}`;
    probeLogs.push(line);
    runtime.logger(line);
  };
  probeLog(
    `start type=long_context family=${targetFamily} endpoint=${endpointPath} target_input_tokens=${targetInputTokens} budget_source=response_usage`,
  );
  const requestProfile = getActiveProbeRequestProfile(runtime);
  const profiledReasoningEffort = resolveActiveProbeReasoningEffort(
    targetModel,
    requestProfile.reasoning?.effort,
  );
  probeLog(
    `profile type=long_context family=${targetFamily} user_agent=${requestProfile.headers["user-agent"] || "-"} reasoning_effort=${profiledReasoningEffort}`,
  );

  const finalizeSample = (classified, attempt, extra = {}) => {
    const budgetDetail = buildLongContextBudgetDetail({
      targetInputTokens,
      observedInputTokens: extra.observedInputTokens ?? attempt?.inputTokens ?? null,
      estimatedInputTokens: extra.estimatedInputTokens ?? null,
      baselineInputTokens: extra.baselineInputTokens ?? null,
      seedInputTokens: extra.seedInputTokens ?? null,
      unitCount: extra.unitCount ?? null,
      calibrationRounds: extra.calibrationRounds ?? null,
      tokenBudgetSource: "response_usage",
    });
    const primaryExcerpt = attempt?.requestError
      ? `${attempt.requestError?.message || attempt.requestError}`
      : attempt?.responseBodyExcerpt;
    const errorExcerpt = combineProbeDetail(primaryExcerpt, budgetDetail);
    const modelContext = attempt?.modelContext || createRequestModelContext(targetModel, targetModel);
    const sample = {
      probe_type: "long_context",
      target_model: targetModel,
      target_family: targetFamily,
      endpoint_path: endpointPath,
      result: classified.result,
      result_type: classified.resultType || null,
      confidence: classified.confidence ?? null,
      http_status: attempt?.responseStatus ?? null,
      duration_ms: attempt?.duration_ms ?? 0,
      error_excerpt: errorExcerpt,
      upstream_model: modelContext.upstreamModel,
      stream_model: modelContext.streamModel,
      final_response_model: modelContext.finalResponseModel,
      observed_models: [...modelContext.observedModels],
      observed_fingerprints: [...modelContext.observedFingerprints],
      requested_input_tokens: targetInputTokens,
      observed_input_tokens: extra.observedInputTokens ?? attempt?.inputTokens ?? null,
      estimated_input_tokens: extra.estimatedInputTokens ?? null,
      token_budget_source: "response_usage",
      calibration_rounds: extra.calibrationRounds ?? null,
      evidence_logs: [],
    };
    appendProbeOutcomeEvidenceLogs(probeLog, sample, sample.error_excerpt);
    sample.evidence_logs = collectProbeEvidenceLogs(probeLogs, "long_context");
    pushProbeSample(runtime.probeMonitor, sample);
    applyProbeResultCounters(runtime.probeMonitor, sample);
    return sample;
  };

  const runBudgetAttempt = async (unitCount, phase) =>
    executeProbeAttempt(runtime, {
      endpointPath,
      payload: buildLongContextProbePayload(targetModel, unitCount, phase, requestProfile),
      targetModel,
    });

  const baselineAttempt = await runBudgetAttempt(0, "baseline");
  const baselineClassified = classifyLongContextProbeResult(
    baselineAttempt.responseStatus,
    baselineAttempt.parsedBody,
    baselineAttempt.requestError,
  );
  if (baselineClassified.result !== "pass") {
    return finalizeSample(baselineClassified, baselineAttempt, {
      calibrationRounds: 1,
      unitCount: 0,
    });
  }
  if (!Number.isInteger(baselineAttempt.inputTokens)) {
    return finalizeSample(
      { result: "indeterminate", confidence: null },
      baselineAttempt,
      {
        calibrationRounds: 1,
        unitCount: 0,
      },
    );
  }

  const seedUnitCount = Math.max(
    1024,
    Math.min(LONG_CONTEXT_PROBE_SEED_UNIT_COUNT, targetInputTokens),
  );
  const seedAttempt = await runBudgetAttempt(seedUnitCount, "seed");
  const seedClassified = classifyLongContextProbeResult(
    seedAttempt.responseStatus,
    seedAttempt.parsedBody,
    seedAttempt.requestError,
  );
  if (seedClassified.result !== "pass") {
    return finalizeSample(seedClassified, seedAttempt, {
      baselineInputTokens: baselineAttempt.inputTokens,
      calibrationRounds: 2,
      unitCount: seedUnitCount,
    });
  }
  if (!Number.isInteger(seedAttempt.inputTokens) || seedAttempt.inputTokens <= baselineAttempt.inputTokens) {
    return finalizeSample(
      { result: "indeterminate", confidence: null },
      seedAttempt,
      {
        baselineInputTokens: baselineAttempt.inputTokens,
        calibrationRounds: 2,
        unitCount: seedUnitCount,
      },
    );
  }

  let unitCount = estimateLongContextUnitCount(
    baselineAttempt.inputTokens,
    seedAttempt.inputTokens,
    seedUnitCount,
    targetInputTokens,
  );
  if (!Number.isInteger(unitCount) || unitCount <= 0) {
    return finalizeSample(
      { result: "indeterminate", confidence: null },
      seedAttempt,
      {
        baselineInputTokens: baselineAttempt.inputTokens,
        seedInputTokens: seedAttempt.inputTokens,
        calibrationRounds: 2,
        unitCount: seedUnitCount,
      },
    );
  }

  let finalAttempt = seedAttempt;
  let estimatedInputTokens = null;
  let calibrationRounds = 2;

  for (let attemptIndex = 0; attemptIndex < LONG_CONTEXT_PROBE_MAX_BUDGET_ATTEMPTS; attemptIndex += 1) {
    estimatedInputTokens =
      baselineAttempt.inputTokens +
      Math.max(0, seedAttempt.inputTokens - baselineAttempt.inputTokens) *
        (unitCount / seedUnitCount);
    probeLog(
      `budget type=long_context family=${targetFamily} target_input_tokens=${targetInputTokens} baseline_input_tokens=${baselineAttempt.inputTokens} seed_input_tokens=${seedAttempt.inputTokens} unit_count=${unitCount} estimated_input_tokens=${Math.round(estimatedInputTokens)}`,
    );
    finalAttempt = await runBudgetAttempt(
      unitCount,
      attemptIndex === 0 ? "budget" : `budget_refine_${attemptIndex}`,
    );
    calibrationRounds += 1;
    const finalClassified = classifyLongContextProbeResult(
      finalAttempt.responseStatus,
      finalAttempt.parsedBody,
      finalAttempt.requestError,
    );
    if (finalClassified.result !== "pass") {
      return finalizeSample(finalClassified, finalAttempt, {
        baselineInputTokens: baselineAttempt.inputTokens,
        seedInputTokens: seedAttempt.inputTokens,
        estimatedInputTokens: Math.round(estimatedInputTokens),
        calibrationRounds,
        unitCount,
      });
    }
    if (
      Number.isInteger(finalAttempt.inputTokens) &&
      finalAttempt.inputTokens >= targetInputTokens - LONG_CONTEXT_PROBE_TOKEN_TOLERANCE
    ) {
      return finalizeSample(finalClassified, finalAttempt, {
        observedInputTokens: finalAttempt.inputTokens,
        baselineInputTokens: baselineAttempt.inputTokens,
        seedInputTokens: seedAttempt.inputTokens,
        estimatedInputTokens: Math.round(estimatedInputTokens),
        calibrationRounds,
        unitCount,
      });
    }
    if (!Number.isInteger(finalAttempt.inputTokens)) {
      break;
    }
    const remainingTokens = targetInputTokens - finalAttempt.inputTokens;
    if (remainingTokens <= LONG_CONTEXT_PROBE_TOKEN_TOLERANCE) {
      return finalizeSample(finalClassified, finalAttempt, {
        observedInputTokens: finalAttempt.inputTokens,
        baselineInputTokens: baselineAttempt.inputTokens,
        seedInputTokens: seedAttempt.inputTokens,
        estimatedInputTokens: Math.round(estimatedInputTokens),
        calibrationRounds,
        unitCount,
      });
    }
    const nextUnitCount = unitCount + Math.max(1, Math.ceil(
      remainingTokens /
        ((seedAttempt.inputTokens - baselineAttempt.inputTokens) / seedUnitCount),
    ));
    if (!Number.isInteger(nextUnitCount) || nextUnitCount <= unitCount) {
      break;
    }
    unitCount = nextUnitCount;
  }

  return finalizeSample(
    { result: "indeterminate", confidence: null },
    finalAttempt,
    {
      observedInputTokens: finalAttempt.inputTokens ?? null,
      baselineInputTokens: baselineAttempt.inputTokens,
      seedInputTokens: seedAttempt.inputTokens,
      estimatedInputTokens: estimatedInputTokens === null ? null : Math.round(estimatedInputTokens),
      calibrationRounds,
      unitCount,
    },
  );
}

async function runImageInputProbe(runtime, targetModel, targetFamily) {
  const endpointPath =
    runtime.probeMonitor.last_successful_endpoint ||
    runtime.config.active_probe.endpoint_candidates[0] ||
    "/responses";
  const payload = {
    model: targetModel,
    input: [
      {
        role: "user",
        content: [
          {
            type: "input_text",
            text: "__crg_image_input_probe__ 请只回答图片里的大写字母。",
          },
          {
            type: "input_image",
            image_url: PROBE_IMAGE_DATA_URL,
          },
        ],
      },
    ],
  };
  return executeProbeRequest(runtime, {
    probeType: "image_input",
    endpointPath,
    payload,
    targetModel,
    targetFamily,
    classifyResult: classifyImageProbeResult,
  });
}

async function runResponseStructureProbe(runtime, targetModel, targetFamily) {
  const endpointPath =
    runtime.probeMonitor.last_successful_endpoint ||
    runtime.config.active_probe.endpoint_candidates[0] ||
    "/responses";
  const probeLogs = [];
  const probeLog = (message) => {
    const line = `[probe] ${message}`;
    probeLogs.push(line);
    runtime.logger(line);
  };
  probeLog(`start type=response_structure family=${targetFamily} endpoint=${endpointPath}`);
  const attempts = [];
  const repeatCount = runtime.config.active_probe.response_structure.repeat_count;
  for (let index = 0; index < repeatCount; index += 1) {
    const payload = {
      model: targetModel,
      input: [
        {
          role: "user",
          content: [
            {
              type: "input_text",
              text:
                '__crg_response_structure_probe__ 请只输出 JSON，不要额外文本。把 a=1,b=2,c=3 转成 {"items":[{"key":"a","value":1},{"key":"b","value":2},{"key":"c","value":3}]}',
            },
          ],
        },
      ],
    };
    attempts.push(
      await executeProbeAttempt(runtime, {
        endpointPath,
        payload,
        targetModel,
      }),
    );
  }
  const classified = classifyResponseStructureProbeResult(attempts);
  const aggregateContext = buildAggregateProbeContext(targetModel);
  for (const attempt of attempts) {
    mergeAggregateProbeAttempt(aggregateContext, attempt);
  }
  const sample = buildAggregateProbeSample({
    probeType: "response_structure",
    targetModel,
    targetFamily,
    endpointPath,
    classified,
    attempts,
    aggregateContext,
    probeLogs,
  });
  appendProbeOutcomeEvidenceLogs(probeLog, sample, sample.error_excerpt);
  sample.evidence_logs = collectProbeEvidenceLogs(probeLogs, "response_structure");
  pushProbeSample(runtime.probeMonitor, sample);
  applyProbeResultCounters(runtime.probeMonitor, sample);
  return sample;
}

async function runIdentityConsistencyProbe(runtime, targetModel, targetFamily) {
  const endpointPath =
    runtime.probeMonitor.last_successful_endpoint ||
    runtime.config.active_probe.endpoint_candidates[0] ||
    "/responses";
  const probeLogs = [];
  const probeLog = (message) => {
    const line = `[probe] ${message}`;
    probeLogs.push(line);
    runtime.logger(line);
  };
  probeLog(`start type=identity_consistency family=${targetFamily} endpoint=${endpointPath}`);
  const attempts = [];
  const repeatCount = runtime.config.active_probe.identity_consistency.repeat_count;
  for (let index = 0; index < repeatCount; index += 1) {
    const payload = {
      model: targetModel,
      input: [
        {
          role: "user",
          content: [
            {
              type: "input_text",
              text:
                '__crg_identity_probe__ 请只输出 JSON：{"self_reported_model":"...","self_reported_family":"...","claims_image_input":true,"claims_cutoff":"YYYY-MM-DD or unknown"}',
            },
          ],
        },
      ],
    };
    attempts.push(
      await executeProbeAttempt(runtime, {
        endpointPath,
        payload,
        targetModel,
      }),
    );
  }
  const classified = classifyIdentityConsistencyProbeResult(attempts);
  const aggregateContext = buildAggregateProbeContext(targetModel);
  for (const attempt of attempts) {
    mergeAggregateProbeAttempt(aggregateContext, attempt);
  }
  const sample = buildAggregateProbeSample({
    probeType: "identity_consistency",
    targetModel,
    targetFamily,
    endpointPath,
    classified,
    attempts,
    aggregateContext,
    probeLogs,
  });
  appendProbeOutcomeEvidenceLogs(probeLog, sample, sample.error_excerpt);
  sample.evidence_logs = collectProbeEvidenceLogs(probeLogs, "identity_consistency");
  pushProbeSample(runtime.probeMonitor, sample);
  applyProbeResultCounters(runtime.probeMonitor, sample);
  return sample;
}

async function runKnowledgeCutoffProbe(runtime, targetModel, targetFamily) {
  const endpointPath =
    runtime.probeMonitor.last_successful_endpoint ||
    runtime.config.active_probe.endpoint_candidates[0] ||
    "/responses";
  const probeLogs = [];
  const probeLog = (message) => {
    const line = `[probe] ${message}`;
    probeLogs.push(line);
    runtime.logger(line);
  };
  probeLog(`start type=knowledge_cutoff family=${targetFamily} endpoint=${endpointPath}`);
  const maxQuestions = Math.max(1, runtime.config.active_probe.knowledge_cutoff.max_questions);
  const selectedQuestions = KNOWLEDGE_CUTOFF_PROBE_QUESTIONS.slice(0, maxQuestions);
  const results = [];
  for (const question of selectedQuestions) {
    const payload = {
      model: targetModel,
      input: [
        {
          role: "user",
          content: [{ type: "input_text", text: question.prompt }],
        },
      ],
    };
    results.push({
      id: question.id,
      validate: question.validate,
      attempt: await executeProbeAttempt(runtime, {
        endpointPath,
        payload,
        targetModel,
      }),
    });
  }
  const classified = classifyKnowledgeCutoffProbeResult(results);
  const aggregateContext = buildAggregateProbeContext(targetModel);
  for (const result of results) {
    mergeAggregateProbeAttempt(aggregateContext, result.attempt);
  }
  const sample = buildAggregateProbeSample({
    probeType: "knowledge_cutoff",
    targetModel,
    targetFamily,
    endpointPath,
    classified,
    attempts: results.map((item) => item.attempt),
    aggregateContext,
    probeLogs,
  });
  appendProbeOutcomeEvidenceLogs(probeLog, sample, sample.error_excerpt);
  sample.evidence_logs = collectProbeEvidenceLogs(probeLogs, "knowledge_cutoff");
  pushProbeSample(runtime.probeMonitor, sample);
  applyProbeResultCounters(runtime.probeMonitor, sample);
  return sample;
}

function buildTargetModelForFamily(localModel, targetFamily) {
  const normalizedFamily = normalizeModelFamily(targetFamily);
  if (!TRACKED_LOCAL_MODEL_FAMILIES.has(normalizedFamily)) {
    return null;
  }
  const localValue = `${localModel || ""}`.trim();
  if (localValue && normalizeModelFamily(localValue) === normalizedFamily) {
    return localValue;
  }
  return normalizedFamily;
}

function resolveActiveProbeTargets(config, localModel) {
  const selectedFamilies = normalizeTrackedFamilyList(config?.active_probe?.target_families, []);
  if (selectedFamilies.length > 0) {
    return selectedFamilies
      .map((family) => ({
        family,
        model: buildTargetModelForFamily(localModel, family),
      }))
      .filter((entry) => entry.model);
  }
  const localFamily = normalizeModelFamily(localModel);
  if (!TRACKED_LOCAL_MODEL_FAMILIES.has(localFamily)) {
    return [];
  }
  return [{ family: localFamily, model: localModel }];
}

async function runActiveProbeOnce(runtime) {
  const localModel = await getLocalConfigModel(runtime);
  const targets = resolveActiveProbeTargets(runtime.config, localModel);
  runtime.probeMonitor.total_runs += 1;

  if (targets.length === 0) {
    runtime.probeMonitor.last_target_model = localModel;
    runtime.probeMonitor.last_target_family = normalizeModelFamily(localModel);
    runtime.probeMonitor.skipped_runs += 1;
    runtime.logger(
      `[probe] skip reason=untracked_family family=${normalizeModelFamily(localModel)}`,
    );
    return;
  }

  for (const target of targets) {
    const targetModel = target.model;
    const targetFamily = target.family;
    runtime.probeMonitor.last_target_model = targetModel;
    runtime.probeMonitor.last_target_family = targetFamily;

    if (runtime.config.active_probe.long_context.enabled) {
      await runLongContextProbe(runtime, targetModel, targetFamily);
    }
    if (runtime.config.active_probe.image_input.enabled) {
      await runImageInputProbe(runtime, targetModel, targetFamily);
    }
    if (runtime.config.active_probe.response_structure.enabled) {
      await runResponseStructureProbe(runtime, targetModel, targetFamily);
    }
    if (runtime.config.active_probe.identity_consistency.enabled) {
      await runIdentityConsistencyProbe(runtime, targetModel, targetFamily);
    }
    if (runtime.config.active_probe.knowledge_cutoff.enabled) {
      await runKnowledgeCutoffProbe(runtime, targetModel, targetFamily);
    }
  }
}

async function safeRunActiveProbeOnce(runtime, options = {}) {
  const manual = Boolean(options?.manual);
  const overrideActiveProbeConfig = options?.activeProbeConfig || null;
  if (!runtime.config.active_probe.enabled && !manual) {
    return;
  }
  if (runtime.probeMonitor.running) {
    runtime.logger("[probe] skip reason=already_running");
    return false;
  }
  runtime.probeMonitor.running = true;
  runtime.probeMonitor.last_started_at = new Date().toISOString();
  const previousActiveProbeConfig = runtime.config.active_probe;
  try {
    if (overrideActiveProbeConfig) {
      runtime.config = {
        ...runtime.config,
        active_probe: overrideActiveProbeConfig,
      };
    }
    await runActiveProbeOnce(runtime);
    return true;
  } catch (error) {
    runtime.logger(`[probe-error] ${error?.stack || error}`);
  } finally {
    if (overrideActiveProbeConfig) {
      runtime.config = {
        ...runtime.config,
        active_probe: previousActiveProbeConfig,
      };
    }
    runtime.probeMonitor.running = false;
    runtime.probeMonitor.last_finished_at = new Date().toISOString();
  }
  return false;
}

function clearActiveProbeSchedule(runtime) {
  if (runtime.probeStartupTimer) {
    clearTimeout(runtime.probeStartupTimer);
    runtime.probeStartupTimer = null;
  }
  if (runtime.probeTimer) {
    clearInterval(runtime.probeTimer);
    runtime.probeTimer = null;
  }
}

function scheduleActiveProbes(runtime) {
  clearActiveProbeSchedule(runtime);
  if (!runtime.config.active_probe.enabled) {
    return;
  }
  const startupDelayMs = runtime.config.active_probe.startup_delay_ms;
  runtime.probeStartupTimer = setTimeout(() => {
    safeRunActiveProbeOnce(runtime).catch(() => {});
    runtime.probeTimer = setInterval(() => {
      safeRunActiveProbeOnce(runtime).catch(() => {});
    }, runtime.config.active_probe.interval_ms);
    runtime.probeTimer?.unref?.();
  }, startupDelayMs);
  runtime.probeStartupTimer?.unref?.();
}

function buildRuntimePaths(configPath, logPath) {
  const configDirectory = path.dirname(configPath);
  const stateRoot =
    path.basename(configDirectory).toLowerCase() === "config"
      ? path.dirname(configDirectory)
      : configDirectory;
  return {
    stateRoot,
    statePath: path.join(stateRoot, "state.json"),
    pidPath: path.join(stateRoot, "gateway.pid"),
    analyticsRoot: path.join(stateRoot, "analytics"),
    interceptErrorsPath: path.join(stateRoot, "intercept-errors.json"),
    configPath,
    logPath,
  };
}

async function readOptionalJson(jsonPath) {
  try {
    const content = await readFile(jsonPath, "utf8");
    return JSON.parse(content);
  } catch {
    return null;
  }
}

async function writeConfig(configPath, config) {
  // 仅用于隔离回归，稳定复现两个管理请求同时保存配置的窗口。
  const testDelayText = `${process.env.CODEX_RETRY_GATEWAY_TEST_CONFIG_WRITE_DELAY_MS || ""}`;
  const testDelayMs = /^\d+$/.test(testDelayText) ? Number(testDelayText) : 0;
  if (
    Number.isSafeInteger(testDelayMs) &&
    testDelayMs > 0 &&
    testDelayMs <= CONFIG_WRITE_TEST_MAX_DELAY_MS
  ) {
    await new Promise((resolve) => setTimeout(resolve, testDelayMs));
  }

  const tempPath = `${configPath}.${process.pid}.${Date.now()}.${crypto.randomUUID()}.tmp`;
  try {
    await writeFile(tempPath, `${JSON.stringify(config, null, 2)}\n`, {
      encoding: "utf8",
      mode: 0o600,
    });
    await chmod(tempPath, 0o600);
    if (process.platform !== "win32") {
      const tempStat = await stat(tempPath);
      if ((tempStat.mode & 0o077) !== 0) {
        throw new Error("配置临时文件权限不是 owner-private");
      }
    }
    await rename(tempPath, configPath);
  } finally {
    try {
      await rm(tempPath, { force: true });
    } catch {
      // 配置临时文件的清理失败不能覆盖原始写入错误。
    }
  }
}

function extractProviderBaseUrl(content, providerName) {
  const section = extractProviderConfigSection(content, providerName);
  if (!section) {
    return null;
  }
  const baseUrlMatch = section.match(/^\s*base_url\s*=\s*"([^"]+)"\s*$/m);
  return baseUrlMatch ? baseUrlMatch[1] : null;
}

async function readRuntimeState(runtime) {
  const cache = runtime.stateCache || (runtime.stateCache = {
    value: null,
    loaded_at_ms: 0,
    promise: null,
  });
  const nowMs = Date.now();
  if (cache.loaded_at_ms > 0 && nowMs - cache.loaded_at_ms < RUNTIME_IDENTITY_CACHE_TTL_MS) {
    return cache.value;
  }
  if (cache.promise) return cache.promise;
  cache.promise = (async () => {
    const state = await readOptionalJson(runtime.paths.statePath);
    if (!state) {
      cache.value = null;
      cache.loaded_at_ms = Date.now();
      cache.promise = null;
      return null;
    }

    let codexCurrentBaseUrl = null;
    let localConfigModel = null;
    let requiresOpenaiAuth = false;
    if (state.codex_config_path) {
      try {
        const codexConfig = await readFile(state.codex_config_path, "utf8");
        if (state.provider_name) {
          codexCurrentBaseUrl = extractProviderBaseUrl(codexConfig, state.provider_name);
          requiresOpenaiAuth =
            extractProviderBooleanSetting(codexConfig, state.provider_name, "requires_openai_auth") === true;
        }
        localConfigModel = extractTopLevelModel(codexConfig);
      } catch {
        codexCurrentBaseUrl = null;
        localConfigModel = null;
        requiresOpenaiAuth = false;
      }
    }

    cache.value = {
      ...state,
      codex_current_base_url: codexCurrentBaseUrl,
      local_config_model: localConfigModel,
      requires_openai_auth: requiresOpenaiAuth,
    };
    cache.loaded_at_ms = Date.now();
    cache.promise = null;
    return cache.value;
  })().catch((error) => {
    cache.promise = null;
    throw error;
  });
  return cache.promise;
}

function invalidateRuntimeStateCache(runtime, value = null) {
  runtime.stateCache = {
    value,
    loaded_at_ms: value === null ? 0 : Date.now(),
    promise: null,
  };
  runtime.localConfigModelCache = null;
  runtime.localConfigModelCacheLoaded = false;
}

async function restoreRuntimeState(runtime, state) {
  const backupPath = state?.latest_backup_path;
  const codexConfigPath = state?.codex_config_path;

  if (!backupPath || !fs.existsSync(backupPath) || !fs.statSync(backupPath).isFile()) {
    throw new Error(`未找到可恢复备份: ${backupPath || "unknown"}`);
  }
  if (!codexConfigPath) {
    throw new Error("安装状态里缺少 codex_config_path");
  }

  await copyFile(backupPath, codexConfigPath);
  await Promise.all([
    rm(runtime.paths.statePath, { force: true }),
    rm(runtime.paths.pidPath, { force: true }),
  ]);
  invalidateRuntimeStateCache(runtime, null);
}

function jsonResponse(res, statusCode, payload, headers = {}) {
  res.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store, max-age=0",
    pragma: "no-cache",
    ...headers,
  });
  res.end(JSON.stringify(payload));
}

function htmlResponse(res, html) {
  res.writeHead(200, {
    "content-type": "text/html; charset=utf-8",
    "cache-control": "no-store, max-age=0",
    pragma: "no-cache",
  });
  res.end(html);
}

function isLoopbackRemoteAddress(address) {
  const normalized = `${address || ""}`.trim().toLowerCase();
  const withoutMappedPrefix = normalized.startsWith("::ffff:")
    ? normalized.slice("::ffff:".length)
    : normalized;
  return isLoopbackHostname(withoutMappedPrefix);
}

function getManagementMutationRejection(runtime, req) {
  if (!isLoopbackRemoteAddress(req.socket?.remoteAddress)) {
    return {
      code: "management_access_denied",
      message: "管理写操作只允许本机 loopback 访问",
    };
  }
  const originHeader = req.headers.origin;
  if (originHeader === undefined) {
    // curl/CLI 不一定发送 Origin；浏览器跨源写请求会携带并在下方校验。
    return null;
  }
  if (typeof originHeader !== "string" || originHeader === "null") {
    return {
      code: "management_origin_not_allowed",
      message: "管理写操作拒绝当前浏览器来源",
    };
  }
  let origin;
  try {
    origin = new URL(originHeader);
  } catch {
    return {
      code: "management_origin_not_allowed",
      message: "管理写操作拒绝当前浏览器来源",
    };
  }
  const originPort = origin.port || (origin.protocol === "http:" ? "80" : "443");
  if (
    origin.protocol !== "http:" ||
    !isLoopbackHostname(origin.hostname) ||
    originPort !== `${runtime.config.listen_port}` ||
    origin.origin !== originHeader
  ) {
    return {
      code: "management_origin_not_allowed",
      message: "管理写操作拒绝当前浏览器来源",
    };
  }
  return null;
}

function buildEditableConfig(currentConfig, payload) {
  const nextMaxConcurrentRequestsEnabled =
    payload.max_concurrent_requests_enabled === undefined
      ? normalizeMaxConcurrentRequestsEnabled(
          currentConfig.max_concurrent_requests_enabled,
          DEFAULT_CONFIG.max_concurrent_requests_enabled,
        )
      : normalizeEditableMaxConcurrentRequestsEnabled(
          payload.max_concurrent_requests_enabled,
        );
  const nextMaxConcurrentRequests =
    payload.max_concurrent_requests === undefined
      ? normalizeMaxConcurrentRequests(
          currentConfig.max_concurrent_requests,
          DEFAULT_CONFIG.max_concurrent_requests,
        )
      : normalizeEditableMaxConcurrentRequests(payload.max_concurrent_requests);
  const nextReasoning = normalizeIntegerList(payload.reasoning_equals, currentConfig.reasoning_equals);
  const nextInterceptRuleMode =
    payload.intercept_rule_mode === undefined
      ? normalizeInterceptRuleMode(currentConfig.intercept_rule_mode)
      : normalizeInterceptRuleMode(payload.intercept_rule_mode);
  const nextReasoningMatchMode =
    payload.reasoning_match_mode === undefined
      ? normalizeReasoningMatchMode(currentConfig.reasoning_match_mode)
      : normalizeReasoningMatchMode(payload.reasoning_match_mode);
  const nextEndpoints = normalizeStringList(payload.endpoints, currentConfig.endpoints).map(normalizePath);
  const nextStatusCode =
    payload.non_stream_status_code === undefined
      ? currentConfig.non_stream_status_code
      : Number.parseInt(`${payload.non_stream_status_code}`, 10);
  const nextInterceptStreaming =
    payload.intercept_streaming === undefined
      ? currentConfig.intercept_streaming !== false
      : Boolean(payload.intercept_streaming);
  const nextInterceptNonStreaming =
    payload.intercept_non_streaming === undefined
      ? currentConfig.intercept_non_streaming !== false
      : Boolean(payload.intercept_non_streaming);
  const nextGuardRetryAttempts =
    payload.guard_retry_attempts === undefined
      ? currentConfig.guard_retry_attempts
      : normalizeGuardRetryAttempts(payload.guard_retry_attempts);
  const nextRetryUpstreamCapacityErrors =
    payload.retry_upstream_capacity_errors === undefined
      ? currentConfig.retry_upstream_capacity_errors !== false
      : Boolean(payload.retry_upstream_capacity_errors);
  const legacyCapacityAction = nextRetryUpstreamCapacityErrors
    ? UPSTREAM_ERROR_ACTION_RETRY_THEN_PASS_THROUGH
    : UPSTREAM_ERROR_ACTION_PASS_THROUGH;
  const requestedCapacityErrorAction = normalizeUpstreamErrorAction(
    payload.capacity_error_action,
    payload.retry_upstream_capacity_errors === undefined
      ? currentConfig.capacity_error_action || DEFAULT_CONFIG.capacity_error_action
      : legacyCapacityAction,
  );
  const requestedHttp429Action = normalizeUpstreamErrorAction(
    payload.http_429_action,
    currentConfig.http_429_action || DEFAULT_CONFIG.http_429_action,
  );
  const capacityLegacyPolicyRequested =
    payload.capacity_error_action !== undefined ||
    payload.retry_upstream_capacity_errors !== undefined;
  const nextCapacityRetry = payload.capacity_retry !== undefined
    ? normalizeRetryPolicyPatch(
        payload.capacity_retry,
        currentConfig.capacity_retry,
        DEFAULT_CONFIG.capacity_retry,
        "capacity_retry",
      )
    : capacityLegacyPolicyRequested
      ? buildLegacyRetryPolicy(
          requestedCapacityErrorAction,
          nextGuardRetryAttempts,
          DEFAULT_CONFIG.capacity_retry,
          "capacity_retry",
        )
      : normalizeRetryPolicyPatch(
          undefined,
          currentConfig.capacity_retry,
          DEFAULT_CONFIG.capacity_retry,
          "capacity_retry",
        );
  const nextHttp429Retry = payload.http_429_retry !== undefined
    ? normalizeRetryPolicyPatch(
        payload.http_429_retry,
        currentConfig.http_429_retry,
        DEFAULT_CONFIG.http_429_retry,
        "http_429_retry",
      )
    : payload.http_429_action !== undefined
      ? buildLegacyRetryPolicy(
          requestedHttp429Action,
          nextGuardRetryAttempts,
          DEFAULT_CONFIG.http_429_retry,
          "http_429_retry",
        )
      : normalizeRetryPolicyPatch(
          undefined,
          currentConfig.http_429_retry,
          DEFAULT_CONFIG.http_429_retry,
          "http_429_retry",
        );
  const nextCapacityErrorAction = payload.capacity_retry !== undefined
    ? retryPolicyToLegacyAction(nextCapacityRetry)
    : capacityLegacyPolicyRequested
      ? requestedCapacityErrorAction
      : normalizeUpstreamErrorAction(
          currentConfig.capacity_error_action,
          retryPolicyToLegacyAction(nextCapacityRetry),
        );
  const nextHttp429Action = payload.http_429_retry !== undefined
    ? retryPolicyToLegacyAction(nextHttp429Retry)
    : payload.http_429_action !== undefined
      ? requestedHttp429Action
      : normalizeUpstreamErrorAction(
          currentConfig.http_429_action,
          retryPolicyToLegacyAction(nextHttp429Retry),
        );
  const nextUpstreamUnavailableRetry = normalizeRetryPolicyPatch(
    payload.upstream_unavailable_retry,
    currentConfig.upstream_unavailable_retry,
    DEFAULT_CONFIG.upstream_unavailable_retry,
    "upstream_unavailable_retry",
  );
  const nextHttp4xxRetry = normalizeRetryPolicyPatch(
    payload.http_4xx_retry,
    currentConfig.http_4xx_retry,
    DEFAULT_CONFIG.http_4xx_retry,
    "http_4xx_retry",
  );
  const nextHttp5xxRetry = normalizeRetryPolicyPatch(
    payload.http_5xx_retry,
    currentConfig.http_5xx_retry,
    DEFAULT_CONFIG.http_5xx_retry,
    "http_5xx_retry",
  );
  const nextErrorMessageRetry = normalizeRetryPolicyPatch(
    payload.error_message_retry,
    currentConfig.error_message_retry,
    DEFAULT_CONFIG.error_message_retry,
    "error_message_retry",
  );
  if (
    payload.latency_guard !== undefined &&
    (
      payload.latency_guard === null ||
      typeof payload.latency_guard !== "object" ||
      Array.isArray(payload.latency_guard)
    )
  ) {
    throw new Error("latency_guard 必须是对象");
  }
  const nextLatencyGuard = normalizeLatencyGuardConfig(
    payload.latency_guard === undefined
      ? currentConfig.latency_guard
      : {
          ...currentConfig.latency_guard,
          ...payload.latency_guard,
        },
    DEFAULT_CONFIG.latency_guard,
  );
  const nextStreamAction =
    payload.stream_action === undefined
      ? normalizeStreamAction(currentConfig.stream_action)
      : normalizeStreamAction(payload.stream_action);
  const nextContinuationMarkerText =
    payload.continuation_marker_text === undefined
      ? currentConfig.continuation_marker_text
      : normalizeContinuationMarkerText(
          payload.continuation_marker_text,
          DEFAULT_CONFIG.continuation_marker_text,
        );
  const nextActiveProbe =
    payload.active_probe === undefined
      ? currentConfig.active_probe
      : normalizeActiveProbeConfig({
          ...currentConfig.active_probe,
          ...payload.active_probe,
        });
  const requestedActiveProbeEnabled =
    payload.active_probe === undefined
      ? Boolean(currentConfig.active_probe?.enabled)
      : payload.active_probe?.enabled === undefined
        ? Boolean(currentConfig.active_probe?.enabled)
        : Boolean(payload.active_probe.enabled);
  const nextObservability =
    payload.observability === undefined
      ? normalizeObservabilityConfig(currentConfig.observability)
      : normalizeEditableObservabilityConfig(currentConfig.observability, payload.observability);
  if (payload.credential_ops !== undefined && payload.provider_pool === undefined) {
    throw new Error("credential_ops 只能与完整 provider_pool 快照一起提交");
  }
  const nextProviderPool = payload.provider_pool === undefined
    ? normalizeProviderPoolConfig(currentConfig.provider_pool, {
        allowStoredCredential: true,
      })
    : buildManagedProviderPoolConfig(
        currentConfig.provider_pool,
        payload.provider_pool,
        payload.credential_ops,
      );

  if (nextInterceptRuleMode !== INTERCEPT_RULE_MODE_NONE && nextReasoning.length === 0) {
    throw new Error("reasoning_equals 不能为空");
  }
  if (nextEndpoints.length === 0) {
    throw new Error("endpoints 不能为空");
  }
  if (!Number.isInteger(nextStatusCode) || nextStatusCode < 100 || nextStatusCode > 599) {
    throw new Error("non_stream_status_code 必须是 100-599 的整数");
  }
  if (
    nextInterceptRuleMode !== INTERCEPT_RULE_MODE_NONE &&
    !nextInterceptStreaming &&
    !nextInterceptNonStreaming
  ) {
    throw new Error("流式与非流式至少选择一个拦截目标");
  }
  if (requestedActiveProbeEnabled && nextActiveProbe.target_families.length === 0) {
    throw new Error("开启自动探测前，至少选择一个探测目标模型");
  }

  const nextConfig = {
    ...currentConfig,
    config_schema_version: CONFIG_SCHEMA_VERSION,
    config_revision: normalizeConfigRevision(currentConfig.config_revision),
    max_concurrent_requests_enabled: nextMaxConcurrentRequestsEnabled,
    max_concurrent_requests: nextMaxConcurrentRequests,
    provider_pool: nextProviderPool,
    intercept_rule_mode: nextInterceptRuleMode,
    reasoning_match_mode: nextReasoningMatchMode,
    reasoning_equals: nextReasoning,
    endpoints: nextEndpoints,
    intercept_streaming: nextInterceptStreaming,
    intercept_non_streaming: nextInterceptNonStreaming,
    non_stream_status_code: nextStatusCode,
    guard_retry_attempts: nextGuardRetryAttempts,
    capacity_error_action: nextCapacityErrorAction,
    http_429_action: nextHttp429Action,
    capacity_retry: nextCapacityRetry,
    http_429_retry: nextHttp429Retry,
    upstream_unavailable_retry: nextUpstreamUnavailableRetry,
    http_4xx_retry: nextHttp4xxRetry,
    http_5xx_retry: nextHttp5xxRetry,
    error_message_retry: nextErrorMessageRetry,
    latency_guard: nextLatencyGuard,
    retry_upstream_capacity_errors:
      payload.retry_upstream_capacity_errors === undefined
        ? nextCapacityRetry.enabled
        : nextRetryUpstreamCapacityErrors,
    stream_action: nextStreamAction,
    continuation_marker_text: nextContinuationMarkerText,
    log_match: payload.log_match === undefined ? currentConfig.log_match : Boolean(payload.log_match),
    active_probe: nextActiveProbe,
    observability: nextObservability,
  };
  assertProviderPoolDeploymentBoundary(nextConfig);
  return nextConfig;
}

function createInvalidConfigUpdateError(error) {
  const validationError = new Error(error?.message || String(error));
  validationError.code = "invalid_config";
  return validationError;
}

function createConfigWriteError() {
  const writeError = new Error("配置文件写入失败，当前配置未变更");
  writeError.code = "config_write_failed";
  return writeError;
}

function createConfigRevisionConflictError(currentRevision) {
  const conflictError = new Error("配置已被其它请求更新，请刷新后重试");
  conflictError.code = "config_revision_conflict";
  conflictError.current_revision = currentRevision;
  return conflictError;
}

function assertExpectedConfigRevision(currentConfig, payload) {
  const touchesProviderPool =
    payload.provider_pool !== undefined || payload.credential_ops !== undefined;
  if (payload.expected_revision === undefined) {
    if (touchesProviderPool) {
      throw new Error("provider_pool 更新必须携带 expected_revision");
    }
    return;
  }
  if (!Number.isSafeInteger(payload.expected_revision) || payload.expected_revision < 1) {
    throw new Error("expected_revision 必须是正整数");
  }
  const currentRevision = normalizeConfigRevision(currentConfig.config_revision);
  if (payload.expected_revision !== currentRevision) {
    throw createConfigRevisionConflictError(currentRevision);
  }
}

async function applyRuntimeConfigUpdate(runtime, payload) {
  let nextConfig;
  try {
    // 必须在串行队列实际执行时重新基于最新 runtime 配置合并局部 patch。
    assertExpectedConfigRevision(runtime.config, payload);
    nextConfig = buildEditableConfig(runtime.config, payload);
    const currentRevision = normalizeConfigRevision(runtime.config.config_revision);
    if (currentRevision >= Number.MAX_SAFE_INTEGER) {
      throw new Error("config_revision 已达到安全整数上限");
    }
    nextConfig.config_revision = currentRevision + 1;
  } catch (error) {
    if (error?.code === "config_revision_conflict") {
      throw error;
    }
    throw createInvalidConfigUpdateError(error);
  }

  const previousConfig = runtime.config;
  try {
    await writeConfig(runtime.configPath, nextConfig);
  } catch (error) {
    const code = normalizeInterceptErrorToken(error?.code) || "write_failed";
    try {
      runtime.logger(`[config] write_failed code=${code}`);
    } catch {
      // 配置写入失败不能再因日志异常遮蔽稳定的管理 API 错误。
    }
    throw createConfigWriteError();
  }

  const previousProviderPoolRuntime = runtime.providerPoolRuntime;
  runtime.config = nextConfig;
  runtime.providerPoolRuntime = nextConfig.provider_pool?.enabled
    ? createProviderPoolRuntime(nextConfig.provider_pool, {
        configRevision: nextConfig.config_revision,
        sharedState: runtime.providerPoolSharedState,
        previousRuntime: previousProviderPoolRuntime,
      })
    : null;
  if (previousProviderPoolRuntime) {
    retireProviderPoolRuntime(
      previousProviderPoolRuntime,
      nextConfig.provider_pool?.enabled ? "runtime_replaced" : "provider_pool_disabled",
    );
  }
  publishProviderPoolHealthConfig(runtime);
  publishProviderPoolAffinityConfig(runtime);
  retireDrainedProviderPoolHealthIdentities(runtime, previousProviderPoolRuntime);
  drainProxyExecutionQueue(runtime);
  await applyObservabilityConfigUpdate(runtime, previousConfig);
  scheduleActiveProbes(runtime);
  return nextConfig;
}

function enqueueRuntimeConfigUpdate(runtime, payload) {
  const previousQueue = runtime.config_update_queue || Promise.resolve();
  const update = previousQueue
    .catch(() => {})
    .then(() => applyRuntimeConfigUpdate(runtime, payload));
  // 后续保存必须能在一次验证或 I/O 失败后继续执行。
  runtime.config_update_queue = update.catch(() => {});
  return update;
}

function buildManagementHtml() {
  const uiConfig = {
    statusPath: STATUS_API_PATH,
    reasoningBehaviorPath: REASONING_BEHAVIOR_API_PATH,
    reasoningBehaviorExportPath: REASONING_BEHAVIOR_EXPORT_API_PATH,
    reasoningBackgroundExportMinDays: REASONING_BEHAVIOR_BACKGROUND_EXPORT_MIN_DAYS,
    historicalImportPath: HISTORICAL_IMPORT_API_PATH,
    configPath: CONFIG_API_PATH,
    logsPath: LOGS_API_PATH,
    requestLinksPath: REQUEST_LINKS_API_PATH,
    interceptErrorsPath: INTERCEPT_ERRORS_API_PATH,
    providerPoolHealthReleasePath: PROVIDER_POOL_HEALTH_RELEASE_API_PATH,
    restorePath: RESTORE_API_PATH,
  };

  return `<!doctype html>
<html lang="zh-CN">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Codex Retry Gateway</title>
    <style>
      :root {
        color-scheme: light;
        --bg: #f2ede3;
        --panel: rgba(255, 251, 245, 0.9);
        --panel-strong: #fffdf8;
        --ink: #1f1d1a;
        --muted: #6c655c;
        --accent: #1f6f5f;
        --accent-soft: #d9efe9;
        --warn: #a2512f;
        --line: rgba(31, 29, 26, 0.12);
        --shadow: 0 18px 40px rgba(47, 34, 14, 0.12);
      }

      * {
        box-sizing: border-box;
      }

      html {
        scroll-behavior: smooth;
      }

      body {
        margin: 0;
        min-height: 100vh;
        font-family: "Segoe UI Variable", "Bahnschrift", "Segoe UI", sans-serif;
        color: var(--ink);
        background:
          radial-gradient(circle at top left, rgba(31, 111, 95, 0.22), transparent 34%),
          radial-gradient(circle at top right, rgba(162, 81, 47, 0.18), transparent 26%),
          linear-gradient(180deg, #f8f4ec 0%, var(--bg) 100%);
      }

      .shell {
        max-width: 1080px;
        margin: 0 auto;
        padding: 28px 18px 60px;
      }

      section[id] {
        scroll-margin-top: 20px;
      }

      .side-nav {
        position: fixed;
        z-index: 18;
        top: 28px;
        left: max(16px, calc((100vw - 1080px) / 2 - 148px));
        width: 128px;
        padding: 12px;
        border: 1px solid var(--line);
        border-radius: 22px;
        background:
          linear-gradient(180deg, rgba(255, 251, 245, 0.9), rgba(245, 239, 228, 0.72)),
          repeating-linear-gradient(135deg, rgba(31, 29, 26, 0.04) 0, rgba(31, 29, 26, 0.04) 1px, transparent 1px, transparent 14px);
        box-shadow: var(--shadow);
        backdrop-filter: blur(16px);
      }

      .side-nav-title {
        margin: 0 0 10px;
        color: var(--muted);
        font-size: 12px;
        font-weight: 900;
        letter-spacing: 0.08em;
        text-align: center;
      }

      .side-nav-list {
        display: grid;
        gap: 8px;
      }

      .side-nav a {
        display: block;
        padding: 8px 9px;
        border-radius: 13px;
        color: var(--muted);
        font-size: 12px;
        font-weight: 800;
        line-height: 1.25;
        text-decoration: none;
        text-align: center;
        border: 1px solid transparent;
      }

      .side-nav a:hover,
      .side-nav a:focus-visible {
        color: var(--accent);
        border-color: rgba(31, 111, 95, 0.2);
        background: rgba(31, 111, 95, 0.1);
        outline: none;
      }

      @media (max-width: 1339px) {
        .side-nav {
          position: static;
          width: auto;
          max-width: 1080px;
          margin: 0 auto;
          padding: 10px 18px;
          border-width: 0 0 1px;
          border-radius: 0 0 20px 20px;
          display: flex;
          align-items: center;
          gap: 10px;
          overflow-x: auto;
        }

        .side-nav-title {
          flex: 0 0 auto;
          margin: 0;
        }

        .side-nav-list {
          display: flex;
          gap: 8px;
          min-width: max-content;
        }
      }

      .hero {
        padding: 26px;
        border: 1px solid var(--line);
        border-radius: 28px;
        background: linear-gradient(135deg, rgba(255, 255, 255, 0.78), rgba(249, 242, 228, 0.92));
        box-shadow: var(--shadow);
      }

      .eyebrow {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 6px 12px;
        border-radius: 999px;
        background: var(--accent-soft);
        color: var(--accent);
        font-size: 13px;
        font-weight: 700;
      }

      .hero-heading {
        display: flex;
        align-items: center;
        gap: 28px;
        flex-wrap: wrap;
        margin: 16px 0 8px;
      }

      h1 {
        margin: 0;
        font-size: clamp(30px, 6vw, 48px);
        line-height: 1.05;
      }

      .tg-link {
        display: inline-flex;
        align-items: center;
        min-height: 34px;
        padding: 7px 12px;
        border-radius: 999px;
        border: 1px solid var(--line);
        background: rgba(255, 255, 255, 0.62);
        color: var(--accent);
        font-size: 14px;
        font-weight: 700;
        text-decoration: none;
        word-break: break-word;
      }

      .tg-link:hover {
        border-color: rgba(31, 111, 95, 0.42);
        background: var(--accent-soft);
      }

      .lead {
        margin: 0;
        max-width: 720px;
        font-size: 16px;
        line-height: 1.7;
        color: var(--muted);
      }

      .grid {
        display: grid;
        grid-template-columns: minmax(0, 1fr);
        gap: 18px;
        margin-top: 22px;
      }

      @media (min-width: 900px) {
        .grid {
          grid-template-columns: minmax(0, 1.1fr) minmax(0, 0.9fr);
        }
      }

      .card {
        border: 1px solid var(--line);
        border-radius: 24px;
        background: var(--panel);
        box-shadow: var(--shadow);
        backdrop-filter: blur(10px);
      }

      .card-inner {
        padding: 22px;
      }

      #rulesSection .card-inner,
      #configForm {
        min-width: 0;
      }

      .card h2 {
        margin: 0 0 14px;
        font-size: 18px;
      }

      .stats {
        display: grid;
        gap: 12px;
      }

      @media (min-width: 640px) {
        .stats {
          grid-template-columns: repeat(2, minmax(0, 1fr));
        }
      }

      .stat {
        padding: 14px;
        border-radius: 18px;
        background: var(--panel-strong);
        border: 1px solid rgba(31, 29, 26, 0.08);
      }

      .stat label {
        display: block;
        font-size: 12px;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        color: var(--muted);
        margin-bottom: 6px;
      }

      .stat strong,
      .stat span {
        display: block;
        font-size: 15px;
        line-height: 1.5;
        word-break: break-word;
      }

      form {
        display: grid;
        gap: 16px;
      }

      .field {
        display: grid;
        gap: 8px;
      }

      .field label {
        font-weight: 700;
        font-size: 14px;
      }

      .hint {
        font-size: 12px;
        color: var(--muted);
        line-height: 1.5;
      }

      input,
      textarea,
      select {
        width: 100%;
        border: 1px solid rgba(31, 29, 26, 0.14);
        border-radius: 16px;
        padding: 12px 14px;
        font: inherit;
        color: var(--ink);
        background: #fffdfa;
      }

      textarea {
        min-height: 132px;
        resize: vertical;
      }

      .inline-toggle {
        display: flex;
        align-items: center;
        justify-content: flex-start;
        gap: 10px;
        padding: 12px 14px;
        border-radius: 16px;
        background: var(--panel-strong);
        border: 1px solid rgba(31, 29, 26, 0.08);
      }

      .inline-toggle input[type="checkbox"] {
        width: 16px;
        height: 16px;
        margin: 0;
        padding: 0;
        flex: 0 0 auto;
      }

      .inline-toggle label {
        margin: 0;
        cursor: pointer;
      }

      .rule-mode-field {
        gap: 6px;
      }

      .compact-config-field {
        gap: 6px;
      }

      .compact-config-field label {
        font-size: 12px;
        line-height: 1.25;
      }

      .compact-config-field input,
      .compact-config-field select {
        min-height: 38px;
        padding: 8px 12px;
        border-radius: 14px;
        font-size: 13px;
        line-height: 1.25;
        font-weight: 700;
      }

      .compact-config-field textarea {
        min-height: 104px;
        padding: 10px 12px;
        border-radius: 14px;
        font-size: 13px;
        line-height: 1.35;
        font-weight: 600;
      }

      .compact-config-field.is-formula-locked label {
        color: #8fb9d8;
      }

      .compact-config-field.is-formula-locked input {
        color: #9db6ca;
        background: linear-gradient(135deg, rgba(83, 111, 137, 0.20), rgba(19, 31, 44, 0.78));
        border-color: rgba(126, 180, 220, 0.24);
        box-shadow: inset 0 0 0 1px rgba(13, 24, 34, 0.45);
        cursor: not-allowed;
        opacity: 1;
      }

      .compact-config-field.is-formula-locked .hint {
        color: #82aeca;
      }

      .policy-summary {
        display: grid;
        gap: 6px;
        padding: 13px 14px;
        border-radius: 16px;
        background: linear-gradient(135deg, rgba(32, 230, 195, 0.12), rgba(96, 165, 250, 0.08));
        border: 1px solid rgba(32, 230, 195, 0.24);
      }

      .policy-summary-title,
      .setting-group-title {
        color: var(--muted);
        font-size: 12px;
        font-weight: 900;
        letter-spacing: 0.08em;
        text-transform: uppercase;
      }

      .policy-summary strong {
        min-width: 0;
        font-size: 13px;
        line-height: 1.6;
        overflow-wrap: anywhere;
      }

      .setting-group {
        display: grid;
        gap: 10px;
        padding: 12px;
        border-radius: 16px;
        border: 1px solid rgba(148, 163, 184, 0.14);
        background: rgba(148, 163, 184, 0.06);
      }

      .setting-row {
        display: grid;
        grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
        gap: 10px;
      }

      @media (max-width: 720px) {
        .setting-row {
          grid-template-columns: 1fr;
        }
      }

      .retry-policy-row {
        grid-template-columns: repeat(2, minmax(0, 1fr));
        align-items: end;
      }

      .retry-policy-row > .field {
        min-width: 0;
      }

      .retry-policy-row > .field:first-child {
        grid-column: 1 / -1;
      }

      .retry-policy-switch {
        display: flex;
        align-items: center;
        gap: 10px;
        min-height: 38px;
      }

      .retry-policy-switch input[type="checkbox"] {
        appearance: none;
        position: relative;
        width: 38px;
        height: 22px;
        min-height: 22px;
        margin: 0;
        padding: 0;
        flex: 0 0 auto;
        border: 1px solid rgba(100, 116, 139, 0.42);
        border-radius: 999px;
        background: rgba(100, 116, 139, 0.28);
        cursor: pointer;
        transition: background 140ms ease, border-color 140ms ease;
      }

      .retry-policy-switch input[type="checkbox"]::after {
        content: "";
        position: absolute;
        top: 3px;
        left: 3px;
        width: 14px;
        height: 14px;
        border-radius: 50%;
        background: #ffffff;
        box-shadow: 0 1px 3px rgba(15, 23, 42, 0.28);
        transition: transform 140ms ease;
      }

      .retry-policy-switch input[type="checkbox"]:checked {
        border-color: var(--accent);
        background: var(--accent);
      }

      .retry-policy-switch input[type="checkbox"]:checked::after {
        transform: translateX(16px);
      }

      .retry-policy-switch input[type="checkbox"]:focus-visible {
        outline: 2px solid var(--accent);
        outline-offset: 2px;
      }

      .retry-policy-switch label {
        margin: 0;
        font-size: 13px;
        font-weight: 800;
        line-height: 1.35;
        cursor: pointer;
      }

      @media (max-width: 720px) {
        .retry-policy-row {
          grid-template-columns: 1fr;
        }
      }

      .rule-mode-toggle {
        min-height: 34px;
        padding: 7px 10px;
        border-radius: 12px;
        gap: 8px;
      }

      .rule-mode-toggle input[type="radio"],
      .rule-mode-toggle input[type="checkbox"] {
        width: 16px;
        height: 16px;
        margin: 0;
        padding: 0;
        flex: 0 0 auto;
      }

      .rule-mode-toggle label {
        font-size: 12px;
        line-height: 1.25;
        font-weight: 700;
      }

      .checkbox-group {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 10px;
      }

      .checkbox-chip {
        display: grid;
        grid-template-columns: 16px minmax(0, 1fr);
        align-items: center;
        gap: 8px;
        min-height: 56px;
        padding: 10px 14px;
        border-radius: 14px;
        border: 1px solid rgba(31, 29, 26, 0.08);
        background: var(--panel-strong);
      }

      .checkbox-chip input[type="checkbox"] {
        width: 16px;
        height: 16px;
        margin: 0;
        padding: 0;
        flex: 0 0 auto;
      }

      .compact-field input {
        max-width: none;
      }

      .probe-control-card {
        display: grid;
        gap: 14px;
      }

      .probe-control-title {
        font-size: 12px;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        color: var(--muted);
        margin: 0;
      }

      .probe-control-grid {
        display: grid;
        grid-template-columns: minmax(0, 1.35fr) minmax(220px, 1fr);
        gap: 16px;
        align-items: stretch;
      }

      @media (max-width: 899px) {
        .probe-control-grid {
          grid-template-columns: 1fr;
        }
      }

      .probe-control-side {
        display: grid;
        gap: 12px;
        align-content: start;
      }

      .probe-control-side .field {
        gap: 6px;
      }

      .probe-control-side .field label,
      .probe-control-side .inline-toggle label {
        font-size: 13px;
      }

      .probe-control-side .inline-toggle {
        padding: 10px 12px;
      }

      .probe-control-side.actions-side {
        grid-template-rows: auto 1fr;
      }

      .probe-control-side.actions-side .field {
        align-content: start;
      }

      .probe-control-action {
        display: flex;
        align-items: flex-end;
        justify-content: flex-end;
        min-height: 100%;
      }

      .probe-control-action .primary {
        min-width: 0;
        width: 100%;
      }

      @media (max-width: 899px) {
        .probe-control-action {
          justify-content: stretch;
        }
      }

      .actions {
        display: flex;
        flex-wrap: wrap;
        gap: 12px;
      }

      button {
        border: 0;
        border-radius: 999px;
        padding: 12px 18px;
        font: inherit;
        font-weight: 700;
        cursor: pointer;
      }

      .primary {
        color: white;
        background: linear-gradient(135deg, #236e60, #184f45);
      }

      .secondary {
        color: var(--warn);
        background: #fff4ee;
        border: 1px solid rgba(162, 81, 47, 0.2);
      }

      .message {
        min-height: 24px;
        font-size: 14px;
        line-height: 1.6;
      }

      .message[data-tone="error"] {
        color: #9e2f21;
      }

      .message[data-tone="success"] {
        color: var(--accent);
      }

      .footnote {
        margin-top: 12px;
        font-size: 13px;
        line-height: 1.6;
        color: var(--muted);
      }

      .wide-card {
        grid-column: 1 / -1;
      }

      .live-meta {
        margin: 0 0 12px;
        font-size: 13px;
        line-height: 1.6;
        color: var(--muted);
      }

      .live-subtitle {
        margin: 0 0 6px;
        font-size: 14px;
        font-weight: 800;
      }

      .request-links-toolbar {
        display: flex;
        align-items: end;
        justify-content: space-between;
        gap: 16px;
      }

      .request-links-toolbar .live-meta {
        margin-bottom: 0;
      }

      .request-links-toolbar .live-meta[data-tone="error"] {
        color: #9e2f21;
      }

      .request-links-groups {
        display: grid;
        gap: 18px;
        min-width: 0;
        margin: 14px 0 22px;
      }

      .request-links-group {
        min-width: 0;
      }

      .request-links-group-heading {
        display: flex;
        align-items: baseline;
        justify-content: space-between;
        gap: 16px;
        min-height: 28px;
        margin-bottom: 7px;
      }

      .request-links-group-title {
        display: flex;
        align-items: baseline;
        gap: 8px;
        margin: 0;
        font-size: 14px;
        line-height: 1.4;
        letter-spacing: 0;
      }

      .request-links-group-count {
        color: var(--muted);
        font-size: 11px;
        font-weight: 700;
      }

      .request-links-concurrency {
        display: flex;
        align-items: baseline;
        gap: 7px;
        margin: 0;
        color: var(--muted);
        font-size: 11px;
        font-weight: 700;
      }

      .request-links-concurrency strong {
        color: var(--accent);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 18px;
        line-height: 1;
      }

      .request-links-list {
        max-height: 320px;
        overflow: auto;
        margin: 0;
        padding: 0;
        list-style: none;
      }

      .request-links-group[data-request-links-group="active"] .request-links-list {
        max-height: 220px;
      }

      .request-links-group[data-request-links-group="queued"] .request-links-list {
        max-height: 280px;
      }

      .request-links-table {
        margin: 0;
        overflow: hidden;
        border: 1px solid var(--line);
        border-radius: 8px;
        background: var(--panel-strong);
      }

      .request-links-table-head,
      .request-link-button {
        display: grid;
        grid-template-columns:
          minmax(0, 1.55fr) minmax(96px, 0.95fr) 82px 86px minmax(0, 0.8fr) 52px
          minmax(0, 0.95fr) 80px 68px;
        gap: 8px;
        align-items: center;
      }

      .request-links-table-head {
        min-height: 34px;
        padding: 7px 12px;
        border-bottom: 1px solid var(--line);
        color: var(--muted);
        background: rgba(31, 29, 26, 0.035);
        font-size: 11px;
        font-weight: 800;
        justify-items: center;
        text-align: center;
      }

      .request-link-item {
        border-bottom: 1px solid var(--line);
      }

      .request-link-item:last-child {
        border-bottom: 0;
      }

      .queued-request-link-item {
        border-bottom: 1px solid var(--line);
      }

      .queued-request-link-item:last-child {
        border-bottom: 0;
      }

      .queued-request-link-row {
        display: grid;
        grid-template-columns:
          minmax(0, 1.7fr) minmax(88px, 0.7fr) minmax(72px, 0.55fr)
          minmax(84px, 0.7fr) minmax(112px, 0.8fr);
        gap: 8px;
        align-items: center;
        min-height: 64px;
        padding: 9px 12px;
      }

      .queued-request-link-table-head {
        display: grid;
        grid-template-columns:
          minmax(0, 1.7fr) minmax(88px, 0.7fr) minmax(72px, 0.55fr)
          minmax(84px, 0.7fr) minmax(112px, 0.8fr);
        gap: 8px;
        align-items: center;
        min-height: 34px;
        padding: 7px 12px;
        border-bottom: 1px solid var(--line);
        color: var(--muted);
        background: rgba(31, 29, 26, 0.035);
        font-size: 11px;
        font-weight: 800;
        text-align: center;
      }

      .queued-request-link-cell {
        min-width: 0;
        color: var(--muted);
        font-size: 11px;
        line-height: 1.45;
        text-align: center;
      }

      .queued-request-link-cell strong {
        display: block;
        color: var(--ink);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
        font-weight: 700;
        overflow-wrap: anywhere;
      }

      .queued-request-link-label {
        display: none;
        margin-bottom: 2px;
        color: var(--muted);
        font-size: 10px;
        font-weight: 700;
      }

      .queued-request-link-request {
        min-width: 0;
        text-align: left;
      }

      .queued-request-link-request-head {
        display: flex;
        align-items: baseline;
        flex-wrap: wrap;
        gap: 7px;
        min-width: 0;
      }

      .queued-request-link-url {
        display: block;
        min-width: 0;
        margin-top: 3px;
        color: var(--ink);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
        line-height: 1.45;
        overflow-wrap: anywhere;
      }

      .request-links-queue-pagination {
        display: flex;
        align-items: center;
        justify-content: flex-end;
        flex-wrap: wrap;
        gap: 8px;
        margin-top: 9px;
      }

      .request-links-queue-page-meta {
        min-width: 0;
        color: var(--muted);
        font-size: 11px;
        line-height: 1.45;
        text-align: right;
      }

      .request-links-queue-page-button {
        min-height: 32px;
        padding: 6px 10px;
        border: 1px solid var(--line);
        border-radius: 6px;
        color: var(--ink);
        background: transparent;
        font-size: 12px;
      }

      .request-links-queue-page-button:hover:not(:disabled),
      .request-links-queue-page-button:focus-visible:not(:disabled) {
        color: var(--accent);
        border-color: var(--accent);
        background: rgba(31, 111, 95, 0.055);
        outline: none;
      }

      .request-links-queue-page-button:disabled {
        cursor: default;
        opacity: 0.48;
      }

      .request-link-button {
        width: 100%;
        min-height: 58px;
        padding: 9px 12px;
        border: 0;
        border-radius: 0;
        color: var(--ink);
        background: transparent;
        font: inherit;
        text-align: center;
        cursor: pointer;
        transition: background-color 140ms ease, box-shadow 140ms ease;
      }

      .request-link-button:hover {
        background: rgba(31, 111, 95, 0.065);
      }

      .request-link-button:focus-visible {
        position: relative;
        z-index: 1;
        outline: 2px solid var(--accent);
        outline-offset: -2px;
      }

      .request-link-main {
        width: 100%;
        min-width: 0;
        text-align: center;
      }

      .request-link-main-head {
        display: flex;
        align-items: baseline;
        justify-content: center;
        gap: 8px;
        min-width: 0;
        margin-top: 3px;
      }

      .request-link-time,
      .request-link-method,
      .request-link-cell,
      .request-link-url {
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
        line-height: 1.45;
      }

      .request-link-time {
        color: var(--muted);
        white-space: nowrap;
      }

      .request-link-method {
        color: var(--accent);
        font-weight: 800;
      }

      .request-link-url {
        display: block;
        min-width: 0;
        margin-top: 0;
        overflow: hidden;
        color: var(--ink);
        text-align: center;
        text-overflow: ellipsis;
        white-space: nowrap;
      }

      .request-link-session {
        display: block;
        min-width: 0;
        margin-top: 3px;
        overflow: hidden;
        color: var(--muted);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 10px;
        line-height: 1.35;
        text-align: center;
        text-overflow: ellipsis;
        white-space: nowrap;
      }

      .request-link-cell {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        min-width: 0;
        color: var(--muted);
        text-align: center;
      }

      .request-link-cell strong {
        color: var(--ink);
        font-weight: 700;
      }

      .request-link-cell-label {
        display: none;
        margin-bottom: 2px;
        color: var(--muted);
        font-family: "Segoe UI Variable", "Bahnschrift", "Segoe UI", sans-serif;
        font-size: 10px;
        font-weight: 700;
      }

      .request-link-token-cell {
        overflow-wrap: anywhere;
      }

      .request-link-model-cell {
        gap: 4px;
      }

      .request-link-model-name {
        display: block;
        max-width: 100%;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
      }

      .request-link-reasoning-effort-badge {
        white-space: nowrap;
      }

      .request-link-token-badges {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: center;
        gap: 4px;
        min-width: 0;
      }

      .request-link-http-badges {
        display: flex;
        flex-direction: column;
        flex-wrap: nowrap;
        align-items: center;
        justify-content: center;
        gap: 4px;
        min-width: 0;
      }

      .request-link-badge,
      .request-link-http-badge {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        max-width: 100%;
        min-height: 22px;
        padding: 3px 6px;
        border: 1px solid transparent;
        border-radius: 6px;
        font-size: 10px;
        font-weight: 800;
        line-height: 1.25;
        text-align: center;
        overflow-wrap: anywhere;
      }

      .request-link-badge[data-tone="neutral"] {
        color: #53606a;
        border-color: rgba(83, 96, 106, 0.2);
        background: rgba(83, 96, 106, 0.08);
      }

      .request-link-badge[data-tone="info"] {
        color: #155a91;
        border-color: rgba(21, 90, 145, 0.22);
        background: rgba(53, 139, 214, 0.12);
      }

      .request-link-badge[data-tone="success"],
      .request-link-http-badge[data-tone="success"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-badge[data-tone="warning"],
      .request-link-http-badge[data-tone="warning"] {
        color: #785615;
        border-color: rgba(120, 86, 21, 0.22);
        background: rgba(214, 164, 53, 0.13);
      }

      .request-link-badge[data-tone="danger"],
      .request-link-http-badge[data-tone="danger"] {
        color: #9e2f21;
        border-color: rgba(158, 47, 33, 0.22);
        background: rgba(192, 69, 51, 0.11);
      }

      .request-link-http-badge {
        white-space: nowrap;
      }

      .request-link-http-badge[data-side="client"] {
        color: #155a91;
        border-color: rgba(21, 90, 145, 0.22);
        background: rgba(53, 139, 214, 0.12);
      }

      .request-link-http-badge[data-side="upstream"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-http-badge[data-tone="success"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-http-badge[data-tone="warning"] {
        color: #785615;
        border-color: rgba(120, 86, 21, 0.22);
        background: rgba(214, 164, 53, 0.13);
      }

      .request-link-http-badge[data-tone="danger"] {
        color: #9e2f21;
        border-color: rgba(158, 47, 33, 0.22);
        background: rgba(192, 69, 51, 0.11);
      }

      .request-link-http-empty {
        color: var(--muted);
      }

      .request-link-status,
      .request-link-intercept {
        display: inline-flex;
        align-items: center;
        width: fit-content;
        min-height: 24px;
        padding: 3px 7px;
        border: 1px solid transparent;
        border-radius: 6px;
        font-size: 11px;
        font-weight: 800;
        line-height: 1.2;
        white-space: nowrap;
      }

      .request-link-status-cell,
      .request-link-intercept-cell {
        display: flex;
        align-items: center;
        justify-content: center;
        min-width: 0;
        text-align: center;
      }

      .request-link-status[data-state="preparing"],
      .request-link-status[data-state="retry_waiting"] {
        color: #785615;
        border-color: rgba(120, 86, 21, 0.22);
        background: rgba(214, 164, 53, 0.13);
      }

      .request-link-status[data-state="running"],
      .request-link-status[data-state="dispatch_waiting"] {
        color: #155a91;
        border-color: rgba(21, 90, 145, 0.22);
        background: rgba(53, 139, 214, 0.12);
      }

      .request-link-status[data-state="queued"],
      .request-link-status[data-state="admission_queued"] {
        color: #785615;
        border-color: rgba(120, 86, 21, 0.22);
        background: rgba(214, 164, 53, 0.13);
      }

      .request-link-status[data-state="completed"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-status[data-state="failed"] {
        color: #9e2f21;
        border-color: rgba(158, 47, 33, 0.22);
        background: rgba(192, 69, 51, 0.11);
      }

      .request-link-intercept[data-state="pending"] {
        color: var(--muted);
        border-color: var(--line);
        background: rgba(108, 101, 92, 0.07);
      }

      .request-link-intercept[data-state="not_intercepted"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-intercept[data-state="intercepted"] {
        color: #9e2f21;
        border-color: rgba(158, 47, 33, 0.22);
        background: rgba(192, 69, 51, 0.11);
      }

      .request-link-intercept[data-state="recovered"] {
        color: #17614f;
        border-color: rgba(23, 97, 79, 0.22);
        background: rgba(31, 111, 95, 0.12);
      }

      .request-link-empty {
        padding: 24px 12px;
        color: var(--muted);
        font-size: 13px;
        text-align: center;
      }

      .intercept-errors-section {
        min-width: 0;
        margin: 24px 0 22px;
        padding-top: 20px;
        border-top: 1px solid var(--line);
      }

      .intercept-errors-heading {
        display: flex;
        align-items: baseline;
        justify-content: space-between;
        gap: 16px;
        margin-bottom: 6px;
      }

      .intercept-errors-heading h3 {
        margin: 0;
        font-size: 14px;
        line-height: 1.4;
        letter-spacing: 0;
      }

      .intercept-errors-meta {
        margin: 0 0 10px;
        color: var(--muted);
        font-size: 12px;
        line-height: 1.55;
      }

      .intercept-errors-meta[data-tone="error"] {
        color: #9e2f21;
      }

      .intercept-errors-list {
        display: grid;
        gap: 8px;
        min-width: 0;
      }

      .intercept-errors-empty {
        margin: 0;
        padding: 22px 12px;
        border: 1px solid var(--line);
        border-radius: 8px;
        color: var(--muted);
        background: var(--panel-strong);
        font-size: 13px;
        text-align: center;
      }

      .intercept-error-group {
        min-width: 0;
        overflow: hidden;
        border: 1px solid var(--line);
        border-radius: 8px;
        background: var(--panel-strong);
      }

      .intercept-error-group summary {
        display: grid;
        grid-template-columns:
          minmax(0, 1.6fr) 72px 132px minmax(0, 1fr) minmax(0, 0.9fr);
        gap: 10px;
        align-items: center;
        min-height: 54px;
        padding: 9px 12px;
        cursor: pointer;
      }

      .intercept-error-group summary:hover {
        background: rgba(31, 111, 95, 0.055);
      }

      .intercept-error-group summary:focus-visible {
        outline: 2px solid var(--accent);
        outline-offset: -2px;
      }

      .intercept-error-summary-cell {
        min-width: 0;
        color: var(--muted);
        font-size: 11px;
        line-height: 1.45;
        text-align: center;
      }

      .intercept-error-summary-cell strong,
      .intercept-error-session {
        display: block;
        min-width: 0;
        overflow: hidden;
        color: var(--ink);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
        font-weight: 700;
        text-overflow: ellipsis;
        white-space: nowrap;
      }

      .intercept-error-summary-label {
        display: block;
        margin-bottom: 2px;
        font-size: 10px;
        font-weight: 700;
      }

      .intercept-error-records-meta {
        margin: 0;
        padding: 9px 12px;
        border-top: 1px solid var(--line);
        color: var(--muted);
        font-size: 11px;
        line-height: 1.5;
      }

      .intercept-error-records-wrap {
        max-width: 100%;
        overflow-x: auto;
        border-top: 1px solid var(--line);
      }

      .intercept-error-records-table {
        width: 100%;
        min-width: 1260px;
        border-collapse: collapse;
        font-size: 11px;
      }

      .intercept-error-records-table th,
      .intercept-error-records-table td {
        padding: 8px 9px;
        border-bottom: 1px solid var(--line);
        text-align: center;
        vertical-align: middle;
      }

      .intercept-error-records-table tbody tr:last-child td {
        border-bottom: 0;
      }

      .intercept-error-records-table td {
        font-family: "Cascadia Code", "Consolas", monospace;
        overflow-wrap: anywhere;
      }

      @media (max-width: 1100px) {
        .intercept-error-group summary {
          grid-template-columns: repeat(3, minmax(0, 1fr));
        }

        .intercept-error-summary-cell:first-child {
          grid-column: span 2;
        }
      }

      @media (max-width: 620px) {
        .intercept-errors-heading {
          align-items: flex-start;
          flex-direction: column;
          gap: 4px;
        }

        .intercept-error-group summary {
          grid-template-columns: repeat(2, minmax(0, 1fr));
          padding: 10px;
        }

        .intercept-error-summary-cell:first-child {
          grid-column: 1 / -1;
        }
      }

      .request-link-dialog {
        width: min(960px, calc(100vw - 32px));
        max-width: none;
        max-height: min(86vh, 780px);
        margin: auto;
        padding: 0;
        overflow: hidden;
        border: 1px solid var(--line);
        border-radius: 8px;
        color: var(--ink);
        background: var(--panel-strong);
        box-shadow: 0 24px 70px rgba(31, 29, 26, 0.28);
      }

      .request-link-dialog::backdrop {
        background: rgba(18, 22, 24, 0.58);
      }

      .request-link-dialog-shell {
        display: grid;
        grid-template-rows: auto minmax(0, 1fr);
        max-height: min(86vh, 780px);
      }

      .request-link-dialog-header {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 16px;
        min-height: 58px;
        padding: 12px 16px;
        border-bottom: 1px solid var(--line);
      }

      .request-link-dialog-title-wrap {
        min-width: 0;
      }

      .request-link-dialog-title {
        margin: 0;
        font-size: 17px;
        line-height: 1.3;
      }

      .request-link-dialog-meta {
        margin: 3px 0 0;
        color: var(--muted);
        font-size: 12px;
      }

      .request-link-dialog-close {
        display: grid;
        flex: 0 0 36px;
        width: 36px;
        height: 36px;
        place-items: center;
        padding: 0;
        border: 1px solid var(--line);
        border-radius: 6px;
        color: var(--ink);
        background: transparent;
        font-size: 22px;
        line-height: 1;
        cursor: pointer;
      }

      .request-link-dialog-close:hover,
      .request-link-dialog-close:focus-visible {
        color: var(--accent);
        border-color: var(--accent);
        outline: none;
      }

      .request-link-detail-body {
        overflow: auto;
        padding: 0 16px 18px;
      }

      .request-link-detail-loading,
      .request-link-detail-error {
        margin: 0;
        padding: 28px 0;
        color: var(--muted);
        text-align: center;
      }

      .request-link-detail-error {
        color: #9e2f21;
      }

      .request-link-detail-section {
        padding: 16px 0;
        border-bottom: 1px solid var(--line);
      }

      .request-link-detail-section:last-child {
        border-bottom: 0;
      }

      .request-link-detail-section h4 {
        margin: 0 0 12px;
        font-size: 13px;
        line-height: 1.4;
      }

      .request-link-detail-grid {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 12px 16px;
        margin: 0;
      }

      .request-link-detail-pair {
        min-width: 0;
      }

      .request-link-detail-pair[data-span="2"] {
        grid-column: span 2;
      }

      .request-link-detail-pair[data-span="4"] {
        grid-column: 1 / -1;
      }

      .request-link-detail-pair dt {
        margin: 0 0 3px;
        color: var(--muted);
        font-size: 11px;
        font-weight: 700;
      }

      .request-link-detail-pair dd {
        margin: 0;
        color: var(--ink);
        font-size: 12px;
        line-height: 1.5;
        overflow-wrap: anywhere;
      }

      .request-link-detail-pair dd[data-mono="true"] {
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
      }

      .request-link-detail-pair dd[data-display="badges"] {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 4px;
      }

      .request-link-detail-pair dd[data-display="badges"] .request-link-http-badges {
        align-items: flex-start;
      }

      .request-link-content-meta {
        display: flex;
        flex-wrap: wrap;
        gap: 6px;
        margin: -4px 0 10px;
        color: var(--muted);
        font-size: 11px;
      }

      .request-link-content-meta span {
        display: inline-flex;
        align-items: center;
        min-height: 22px;
        padding: 3px 7px;
        border: 1px solid rgba(83, 96, 106, 0.18);
        border-radius: 6px;
        background: rgba(83, 96, 106, 0.07);
        line-height: 1.25;
      }

      .request-link-content-viewer {
        max-height: 360px;
        margin: 0;
        padding: 12px 14px;
        overflow: auto;
        border: 1px solid var(--line);
        border-radius: 6px;
        color: var(--ink);
        background: rgba(31, 29, 26, 0.035);
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 11px;
        line-height: 1.65;
        white-space: pre-wrap;
        overflow-wrap: anywhere;
        tab-size: 2;
      }

      .request-link-content-empty {
        margin: 0;
        color: var(--muted);
        font-size: 12px;
      }

      .request-link-attempt-wrap {
        overflow-x: auto;
        border: 1px solid var(--line);
        border-radius: 6px;
      }

      .request-link-attempt-table {
        width: 100%;
        min-width: 1120px;
        border-collapse: collapse;
        font-size: 11px;
      }

      .request-link-attempt-table th,
      .request-link-attempt-table td {
        padding: 8px 9px;
        border-bottom: 1px solid var(--line);
        text-align: center;
        vertical-align: middle;
      }

      .request-link-attempt-table tbody tr:last-child td {
        border-bottom: 0;
      }

      .request-link-attempt-table td {
        font-family: "Cascadia Code", "Consolas", monospace;
      }

      .request-link-attempt-table td > .request-link-badge,
      .request-link-attempt-table td > .request-link-http-badges,
      .request-link-attempt-table td > .request-link-token-badges {
        margin-inline: auto;
      }

      @media (max-width: 1100px) {
        .request-links-table-head {
          display: none;
        }

        .queued-request-link-table-head {
          display: none;
        }

        .request-link-button {
          grid-template-columns: minmax(0, 1.45fr) minmax(118px, 0.95fr) 86px 94px;
          gap: 9px 12px;
        }

        .request-link-cell-label {
          display: block;
        }

        .queued-request-link-row {
          grid-template-columns: repeat(2, minmax(0, 1fr));
          gap: 9px 12px;
        }

        .queued-request-link-request {
          grid-column: 1 / -1;
        }

        .queued-request-link-label {
          display: block;
        }
      }

      @media (max-width: 620px) {
        .request-links-toolbar {
          align-items: stretch;
          flex-direction: column;
        }

        .request-links-group-heading {
          align-items: flex-start;
          flex-direction: column;
          gap: 4px;
        }

        .request-link-button {
          grid-template-columns: repeat(2, minmax(0, 1fr));
          gap: 9px 12px;
          min-height: 0;
          padding: 12px;
        }

        .request-link-main {
          grid-column: 1 / -1;
          grid-row: 1;
        }

        .request-link-model-cell {
          grid-column: 1 / -1;
          grid-row: 2;
        }

        .request-link-status-cell {
          grid-column: 1;
          grid-row: 3;
        }

        .request-link-intercept-cell {
          grid-column: 2;
          grid-row: 3;
        }

        .request-link-http-cell,
        .request-link-attempt-cell {
          grid-row: 4;
        }

        .request-link-token-cell {
          grid-column: 1 / -1;
          grid-row: 5;
        }

        .request-link-tps-cell,
        .request-link-duration-cell {
          grid-row: 6;
        }

        .request-link-url {
          white-space: normal;
          overflow-wrap: anywhere;
        }

        .queued-request-link-row {
          grid-template-columns: minmax(0, 1fr);
          gap: 8px;
          padding: 12px;
        }

        .queued-request-link-request {
          grid-column: auto;
        }

        .queued-request-link-cell,
        .queued-request-link-request {
          text-align: left;
        }

        .request-links-queue-pagination {
          align-items: stretch;
          justify-content: stretch;
        }

        .request-links-queue-page-meta {
          width: 100%;
          text-align: left;
        }

        .request-links-queue-page-button {
          flex: 1 1 0;
        }

        .request-link-dialog {
          width: calc(100vw - 16px);
          max-height: calc(100vh - 16px);
        }

        .request-link-dialog-shell {
          max-height: calc(100vh - 16px);
        }

        .request-link-detail-grid {
          grid-template-columns: repeat(2, minmax(0, 1fr));
        }

        .request-link-detail-pair[data-span="4"] {
          grid-column: 1 / -1;
        }
      }

      .log-output {
        margin: 0;
        min-height: 320px;
        max-height: 420px;
        overflow: auto;
        padding: 16px;
        border-radius: 18px;
        border: 1px solid rgba(31, 29, 26, 0.08);
        background: #1e1d1a;
        color: #f4efe7;
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 12px;
        line-height: 1.6;
        white-space: pre-wrap;
        word-break: break-word;
      }

      .distribution {
        display: grid;
        gap: 12px;
      }

      .distribution-item {
        padding: 12px 14px;
        border-radius: 16px;
        background: var(--panel-strong);
        border: 1px solid rgba(31, 29, 26, 0.08);
      }

      .distribution-item strong {
        display: block;
        margin-bottom: 4px;
      }

      .range-bar {
        display: grid;
        grid-template-columns: repeat(2, minmax(150px, 1fr)) auto auto auto;
        gap: 10px;
        align-items: end;
        margin-bottom: 16px;
        padding: 14px;
        border-radius: 18px;
        border: 1px solid rgba(31, 111, 95, 0.16);
        background:
          linear-gradient(135deg, rgba(31, 111, 95, 0.11), rgba(255, 255, 255, 0.68)),
          repeating-linear-gradient(90deg, rgba(31, 111, 95, 0.06) 0, rgba(31, 111, 95, 0.06) 1px, transparent 1px, transparent 14px);
      }

      .range-bar .field {
        gap: 6px;
      }

      .range-bar button {
        min-height: 43px;
        padding: 10px 14px;
        border-radius: 14px;
      }

      .reasoning-range-toolbar {
        grid-template-columns: minmax(150px, 1fr) minmax(150px, 1fr) repeat(5, auto);
        gap: 8px;
        align-items: end;
        margin-bottom: 14px;
        padding: 12px;
        font-size: 12px;
      }

      .reasoning-range-toolbar .field {
        gap: 4px;
      }

      .reasoning-range-toolbar .field label {
        font-size: 12px;
      }

      .reasoning-range-toolbar :is(input, button) {
        min-height: 36px;
        padding: 7px 12px;
        border-radius: 13px;
        font-size: 12px;
      }

      .range-chip {
        display: inline-flex;
        flex-direction: column;
        align-items: center;
        gap: 8px;
        width: fit-content;
        max-width: 100%;
        min-height: 34px;
        margin: 0 0 14px;
        padding: 6px 12px;
        border-radius: 999px;
        background: rgba(31, 111, 95, 0.1);
        color: var(--accent);
        font-size: 12px;
        font-weight: 800;
      }

      .range-status-chip {
        color: var(--muted);
        background: rgba(148, 163, 184, 0.12);
        border: 1px solid rgba(148, 163, 184, 0.2);
        box-shadow: none;
      }

      .range-chip-rail {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: center;
        gap: 10px;
        margin: 14px 0;
      }

      .range-chip-rail .range-chip {
        margin: 0;
      }

      .range-chip-rail #reasoningExportProgress {
        width: min(100%, 440px);
      }

      .historical-import-control-stack {
        display: grid;
        justify-items: start;
        gap: 12px;
        margin-bottom: 16px;
      }

      .historical-import-status {
        min-width: min(100%, 520px);
        min-height: 46px;
        justify-content: center;
        padding: 10px 18px;
        line-height: 1.5;
        text-align: center;
      }

      .historical-import-status-text {
        display: block;
        width: 100%;
      }

      .historical-import-status[data-progress-active="false"] .bar-row {
        display: none;
      }

      .bar-row {
        display: block;
        width: min(420px, 70vw);
        min-height: 8px;
        border-radius: 999px;
        overflow: hidden;
        background: rgba(31, 29, 26, 0.1);
      }

      .bar-row span {
        display: block;
        min-height: 8px;
        border-radius: inherit;
        background: linear-gradient(90deg, #1f6f5f, #8ccfb7);
      }

      .chart-grid {
        display: grid;
        gap: 14px;
        margin: 16px 0;
      }

      @media (min-width: 760px) {
        .chart-grid {
          grid-template-columns: repeat(2, minmax(0, 1fr));
        }
      }

      .signal-chart {
        display: grid;
        gap: 10px;
        min-height: 142px;
        padding: 14px;
        border-radius: 18px;
        border: 1px solid rgba(31, 29, 26, 0.08);
        background:
          linear-gradient(180deg, rgba(255, 253, 248, 0.92), rgba(247, 242, 233, 0.86)),
          repeating-linear-gradient(0deg, transparent 0, transparent 23px, rgba(31, 111, 95, 0.05) 24px);
      }

      .signal-bar {
        display: grid;
        grid-template-columns: minmax(92px, 0.36fr) minmax(120px, 1fr) auto;
        gap: 10px;
        align-items: center;
        font-size: 12px;
      }

      .signal-bar-track {
        min-height: 10px;
        border-radius: 999px;
        overflow: hidden;
        background: rgba(31, 29, 26, 0.08);
      }

      .signal-bar-fill {
        display: block;
        min-height: 10px;
        border-radius: inherit;
        background: linear-gradient(90deg, #1f6f5f, #8ccfb7);
      }

      .reasoning-subtitle {
        margin: 18px 0 10px;
        font-size: 14px;
        color: var(--muted);
      }

      .table-wrap {
        overflow-x: auto;
        border-radius: 18px;
        border: 1px solid rgba(31, 29, 26, 0.08);
        background: var(--panel-strong);
      }

      .coverage-table-wrap {
        width: 100%;
        max-width: none;
        margin: 0;
        overflow-x: hidden;
      }

      .coverage-table-wrap table {
        width: 100%;
        min-width: 0;
        table-layout: fixed;
      }

      .coverage-table-wrap :is(th, td) {
        text-align: center;
        vertical-align: middle;
      }

      .scroll-table-wrap {
        max-height: 380px;
        overflow: auto;
      }

      .scroll-table-wrap table {
        width: max-content;
        min-width: 100%;
      }

      .scroll-table-wrap :is(th, td) {
        white-space: nowrap;
      }

      .table-toolbar {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 10px;
        margin: 18px 0 10px;
      }

      .table-toolbar .reasoning-subtitle {
        margin: 0;
      }

      .compact-select {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        color: var(--muted);
        font-size: 13px;
        font-weight: 800;
        white-space: nowrap;
      }

      .compact-select select {
        min-height: 34px;
        padding: 6px 10px;
        border-radius: 10px;
      }

      table {
        width: 100%;
        border-collapse: collapse;
        min-width: 900px;
      }

      th,
      td {
        padding: 12px 14px;
        border-bottom: 1px solid rgba(31, 29, 26, 0.08);
        text-align: left;
        vertical-align: top;
        font-size: 13px;
        line-height: 1.5;
      }

      th {
        background: rgba(31, 111, 95, 0.08);
      }

      .risk-note {
        margin: 0 0 14px;
        padding: 12px 14px;
        border-radius: 16px;
        background: #fff8ef;
        border: 1px solid rgba(162, 81, 47, 0.18);
        color: #6b3b1f;
        font-size: 13px;
        line-height: 1.7;
      }

      .evidence-details {
        min-width: 220px;
      }

      .evidence-details summary {
        cursor: pointer;
        color: var(--accent);
        font-weight: 700;
      }

      .evidence-log-output {
        margin: 8px 0 0;
        padding: 10px 12px;
        border-radius: 12px;
        background: rgba(31, 29, 26, 0.04);
        white-space: pre-wrap;
        word-break: break-word;
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 12px;
        line-height: 1.6;
      }

      code {
        font-family: "Cascadia Code", "Consolas", monospace;
        font-size: 0.92em;
      }

      #providerPoolSection,
      #providerPoolSection .card-inner,
      .provider-pool-editor-list,
      .provider-editor,
      .provider-editor-body,
      .provider-account-list,
      .provider-route-list {
        min-width: 0;
      }

      .provider-pool-heading,
      .provider-editor-heading,
      .provider-subsection-heading,
      .provider-pool-actions {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 10px;
        flex-wrap: wrap;
      }

      .provider-pool-heading h2,
      .provider-editor-heading h3,
      .provider-subsection-heading h4 {
        margin: 0;
      }

      .provider-pool-revision {
        color: var(--muted);
        font-size: 12px;
        font-weight: 800;
        overflow-wrap: anywhere;
      }

      .provider-pool-root-grid,
      .provider-editor-grid,
      .account-editor-grid,
      .route-editor-grid,
      .provider-pool-runtime-grid {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 10px;
      }

      .provider-pool-root-grid {
        margin-top: 14px;
      }

      .provider-pool-toggle {
        display: grid;
        grid-template-columns: 18px minmax(0, 1fr);
        align-items: center;
        gap: 8px;
        min-height: 38px;
        padding: 8px 10px;
        border: 1px solid var(--line);
        border-radius: 6px;
        background: var(--panel-strong);
      }

      .provider-pool-toggle input[type="checkbox"] {
        width: 16px;
        height: 16px;
        margin: 0;
        padding: 0;
      }

      .provider-pool-toggle label {
        margin: 0;
        font-size: 13px;
        font-weight: 800;
      }

      #providerPoolSection input,
      #providerPoolSection select {
        min-width: 0;
        min-height: 38px;
        padding: 8px 10px;
        border-radius: 6px;
        font-size: 13px;
      }

      #providerPoolSection button {
        min-height: 36px;
        padding: 8px 12px;
        border-radius: 6px;
        font-size: 13px;
      }

      .provider-pool-field {
        display: grid;
        gap: 5px;
        min-width: 0;
      }

      .provider-pool-field > label {
        color: var(--muted);
        font-size: 11px;
        font-weight: 800;
      }

      .provider-pool-span-all {
        grid-column: 1 / -1;
      }

      .provider-pool-editor-list,
      .provider-account-list,
      .provider-route-list,
      .provider-pool-health-list {
        display: grid;
        gap: 10px;
      }

      .provider-pool-editor-list {
        margin-top: 14px;
      }

      .provider-editor {
        border-top: 3px solid var(--accent);
        border-bottom: 1px solid var(--line);
        padding: 14px 0 16px;
      }

      .provider-editor:first-child {
        padding-top: 10px;
      }

      .provider-editor-heading {
        margin-bottom: 12px;
      }

      .provider-editor-heading h3 {
        min-width: 0;
        font-size: 15px;
        overflow-wrap: anywhere;
      }

      .provider-editor-body {
        display: grid;
        gap: 14px;
      }

      .provider-subsection {
        display: grid;
        gap: 10px;
        padding-top: 12px;
        border-top: 1px solid var(--line);
      }

      .provider-subsection-heading h4 {
        font-size: 13px;
      }

      .account-editor,
      .route-editor,
      .provider-pool-health-entry,
      .provider-pool-runtime-item {
        min-width: 0;
        padding: 10px;
        border: 1px solid var(--line);
        border-radius: 6px;
        background: color-mix(in srgb, var(--panel-strong) 82%, transparent);
      }

      .account-editor-grid,
      .route-editor-grid {
        align-items: end;
      }

      .provider-pool-inline-actions {
        display: flex;
        justify-content: flex-end;
        gap: 8px;
        flex-wrap: wrap;
      }

      .provider-pool-actions {
        margin-top: 14px;
        justify-content: flex-start;
      }

      .provider-pool-runtime,
      .provider-pool-health {
        margin-top: 18px;
        padding-top: 14px;
        border-top: 1px solid var(--line);
      }

      .provider-pool-runtime h3,
      .provider-pool-health h3 {
        margin: 0 0 10px;
        font-size: 14px;
      }

      .provider-pool-runtime-item strong,
      .provider-pool-runtime-item span,
      .provider-pool-health-entry strong,
      .provider-pool-health-entry span {
        display: block;
        min-width: 0;
        overflow-wrap: anywhere;
      }

      .provider-pool-runtime-item span,
      .provider-pool-health-entry span {
        margin-top: 4px;
        color: var(--muted);
        font-size: 12px;
        line-height: 1.5;
      }

      .provider-pool-health-entry {
        display: grid;
        grid-template-columns: minmax(0, 1fr) auto;
        align-items: center;
        gap: 10px;
      }

      .provider-pool-empty {
        margin: 0;
        padding: 12px;
        color: var(--muted);
        border: 1px dashed var(--line);
        border-radius: 6px;
        font-size: 13px;
      }

      html[data-theme="dark"] .provider-pool-toggle,
      html[data-theme="dark"] .account-editor,
      html[data-theme="dark"] .route-editor,
      html[data-theme="dark"] .provider-pool-health-entry,
      html[data-theme="dark"] .provider-pool-runtime-item {
        background: var(--panel-strong);
        border-color: rgba(148, 163, 184, 0.18);
      }

      @media (max-width: 720px) {
        .provider-pool-root-grid,
        .provider-editor-grid,
        .account-editor-grid,
        .route-editor-grid,
        .provider-pool-runtime-grid {
          grid-template-columns: minmax(0, 1fr);
        }

        .provider-pool-span-all {
          grid-column: auto;
        }

        .provider-pool-health-entry {
          grid-template-columns: minmax(0, 1fr);
        }

        .provider-pool-health-entry button,
        .provider-pool-actions button,
        .provider-pool-inline-actions button {
          width: 100%;
        }
      }

      html[data-theme="dark"] {
        color-scheme: dark;
        --bg: #06111d;
        --panel: #132236;
        --panel-strong: #17283d;
        --ink: #f4f8ff;
        --muted: #94a3b8;
        --accent: #20e6c3;
        --accent-soft: rgba(32, 230, 195, 0.12);
        --warn: #fb7185;
        --line: rgba(148, 163, 184, 0.18);
        --shadow: none;
      }

      html[data-theme="dark"] body {
        background: #06111d;
      }

      html[data-theme="dark"] .hero,
      html[data-theme="dark"] .card {
        background: var(--panel);
        border-color: var(--line);
        box-shadow: none;
        backdrop-filter: none;
      }

      html[data-theme="dark"] .hero {
        background: #132236;
      }

      html[data-theme="dark"] .stat,
      html[data-theme="dark"] .inline-toggle,
      html[data-theme="dark"] .checkbox-chip,
      html[data-theme="dark"] .range-bar,
      html[data-theme="dark"] .signal-chart,
      html[data-theme="dark"] .table-wrap,
      html[data-theme="dark"] .request-links-table,
      html[data-theme="dark"] .request-link-dialog {
        background: var(--panel-strong);
        border-color: rgba(148, 163, 184, 0.16);
      }

      html[data-theme="dark"] .request-links-table-head,
      html[data-theme="dark"] .queued-request-link-table-head {
        background: rgba(148, 163, 184, 0.07);
      }

      html[data-theme="dark"] .request-link-button:hover {
        background: rgba(32, 230, 195, 0.065);
      }

      html[data-theme="dark"] .request-link-status[data-state="preparing"],
      html[data-theme="dark"] .request-link-status[data-state="retry_waiting"] {
        color: #f4c86a;
      }

      html[data-theme="dark"] .request-link-status[data-state="queued"],
      html[data-theme="dark"] .request-link-status[data-state="admission_queued"] {
        color: #f4c86a;
      }

      html[data-theme="dark"] .request-link-status[data-state="running"],
      html[data-theme="dark"] .request-link-status[data-state="dispatch_waiting"] {
        color: #7cc4ff;
      }

      html[data-theme="dark"] .request-link-status[data-state="completed"],
      html[data-theme="dark"] .request-link-intercept[data-state="not_intercepted"],
      html[data-theme="dark"] .request-link-intercept[data-state="recovered"] {
        color: #69e5c7;
      }

      html[data-theme="dark"] .request-link-status[data-state="failed"],
      html[data-theme="dark"] .request-link-intercept[data-state="intercepted"] {
        color: #fda4af;
      }

      html[data-theme="dark"] .request-link-badge[data-tone="neutral"] {
        color: #cbd5e1;
      }

      html[data-theme="dark"] .request-link-badge[data-tone="info"] {
        color: #7cc4ff;
      }

      html[data-theme="dark"] .request-link-badge[data-tone="success"],
      html[data-theme="dark"] .request-link-http-badge[data-tone="success"] {
        color: #69e5c7;
      }

      html[data-theme="dark"] .request-link-badge[data-tone="warning"],
      html[data-theme="dark"] .request-link-http-badge[data-tone="warning"] {
        color: #f4c86a;
      }

      html[data-theme="dark"] .request-link-badge[data-tone="danger"],
      html[data-theme="dark"] .request-link-http-badge[data-tone="danger"] {
        color: #fda4af;
      }

      html[data-theme="dark"] .eyebrow,
      html[data-theme="dark"] .tg-link {
        color: var(--accent);
        background: rgba(32, 230, 195, 0.08);
        border-color: rgba(32, 230, 195, 0.2);
      }

      html[data-theme="dark"] input,
      html[data-theme="dark"] textarea,
      html[data-theme="dark"] select {
        color: var(--ink);
        background: #0b1728;
        border-color: rgba(148, 163, 184, 0.22);
      }

      html[data-theme="dark"] input:focus,
      html[data-theme="dark"] textarea:focus {
        outline: 2px solid rgba(32, 230, 195, 0.28);
        border-color: rgba(32, 230, 195, 0.5);
      }

      html[data-theme="dark"] .primary {
        color: #03131f;
        background: var(--accent);
      }

      html[data-theme="dark"] .secondary {
        color: #fecdd3;
        background: rgba(251, 113, 133, 0.12);
        border: 1px solid rgba(251, 113, 133, 0.24);
      }

      html[data-theme="dark"] .range-chip {
        color: var(--accent);
        background: rgba(32, 230, 195, 0.1);
      }

      html[data-theme="dark"] .range-status-chip {
        color: #cbd5e1;
        background: rgba(148, 163, 184, 0.12);
        border-color: rgba(148, 163, 184, 0.22);
      }

      html[data-theme="dark"] .signal-bar-track {
        background: rgba(148, 163, 184, 0.16);
      }

      html[data-theme="dark"] .log-output,
      html[data-theme="dark"] .evidence-log-output {
        background: #06111d;
        border-color: rgba(32, 230, 195, 0.16);
        color: #c7f9ef;
      }

      html[data-theme="dark"] th,
      html[data-theme="dark"] td {
        color: #cbd5e1;
        border-bottom-color: rgba(148, 163, 184, 0.12);
      }

      html[data-theme="dark"] th {
        color: var(--ink);
        background: rgba(148, 163, 184, 0.08);
      }

      html[data-theme="dark"] .risk-note {
        color: #cbd5e1;
        background: #0f1d2f;
        border-color: rgba(148, 163, 184, 0.14);
      }

      html[data-theme="dark"] .side-nav {
        background:
          linear-gradient(180deg, rgba(15, 29, 47, 0.94), rgba(11, 23, 40, 0.88)),
          repeating-linear-gradient(135deg, rgba(148, 163, 184, 0.05) 0, rgba(148, 163, 184, 0.05) 1px, transparent 1px, transparent 14px);
        border-color: rgba(148, 163, 184, 0.14);
        box-shadow: 0 20px 45px rgba(0, 0, 0, 0.26);
      }

      html[data-theme="dark"] .side-nav-title {
        color: #9fb2c8;
      }

      html[data-theme="dark"] .side-nav a {
        color: #9aaabc;
      }

      html[data-theme="dark"] .side-nav a:hover,
      html[data-theme="dark"] .side-nav a:focus-visible {
        color: var(--accent);
        background: rgba(32, 230, 195, 0.08);
        border-color: rgba(32, 230, 195, 0.18);
      }

      html[data-theme="dark"] .message[data-tone="error"] {
        color: #fb7185;
      }

      .theme-toggle {
        position: fixed;
        left: 18px;
        bottom: 18px;
        z-index: 20;
        display: flex;
        align-items: center;
        gap: 8px;
        min-height: 42px;
        padding: 0 14px;
        border-radius: 12px;
        border: 1px solid rgba(31, 29, 26, 0.12);
        background: rgba(255, 251, 245, 0.94);
        color: var(--ink);
        box-shadow: 0 10px 28px rgba(47, 34, 14, 0.16);
        font-size: 14px;
        font-weight: 800;
      }

      html[data-theme="dark"] .theme-toggle {
        color: #e2e8f0;
        background: #101827;
        border-color: rgba(148, 163, 184, 0.14);
        box-shadow: none;
      }

      .theme-toggle-icon {
        color: #f59e0b;
        font-size: 17px;
        line-height: 1;
      }

      @media (max-width: 720px) {
        .range-bar {
          grid-template-columns: 1fr;
        }

        .theme-toggle {
          position: static;
          width: fit-content;
          margin: 0 auto 12px;
          min-height: 38px;
          padding: 0 12px;
        }
      }
    </style>
  </head>
  <body>
    <nav class="side-nav" id="sideNav" aria-label="快速导航">
      <p class="side-nav-title">快速导航</p>
      <div class="side-nav-list">
        <a href="#topSection">顶部</a>
        <a href="#statusSection">运行状态</a>
        <a href="#rulesSection">拦截规则</a>
        <a href="#providerPoolSection">供应商池</a>
        <a href="#reasoningBehaviorSection">行为统计</a>
        <a href="#historicalImportSection">历史导入</a>
        <a href="#modelSection">被动探针</a>
        <a href="#probeSection">主动探针</a>
        <a href="#logsSection">实时日志</a>
      </div>
    </nav>
    <div class="shell">
      <section class="hero" id="topSection">
        <div class="eyebrow">本地管理页</div>
        <div class="hero-heading">
          <h1>Codex Retry Gateway</h1>
          <a class="tg-link" href="https://t.me/AI_INPUT_IM" target="_blank" rel="noopener noreferrer">TG群：https://t.me/AI_INPUT_IM</a>
        </div>
        <p class="lead">
          这个页面直接挂在正在运行的 gateway 上。你可以在这里查看当前接管状态、修改 reasoning 拦截条件，并一键恢复 Codex 原设置。
        </p>
      </section>

      <div class="grid">
        <section class="card" id="statusSection">
          <div class="card-inner">
            <h2>运行状态</h2>
            <div class="stats">
              <div class="stat"><label>监听地址</label><strong id="listenValue">-</strong></div>
              <div class="stat"><label>真实上游</label><span id="upstreamValue">-</span></div>
              <div class="stat"><label>当前 Provider</label><span id="providerValue">-</span></div>
              <div class="stat"><label>当前 Codex Base URL</label><span id="codexBaseUrlValue">-</span></div>
              <div class="stat"><label>Config 文件</label><span id="configPathValue">-</span></div>
              <div class="stat"><label>备份文件</label><span id="backupPathValue">-</span></div>
              <div class="stat"><label>本次启动时间</label><span id="startedAtValue">-</span></div>
              <div class="stat"><label>代理请求总数</label><strong id="proxyRequestCountValue">0</strong></div>
              <div class="stat"><label>被检查响应总数</label><strong id="inspectedCountValue">0</strong></div>
              <div class="stat"><label>当前规则命中总数</label><strong id="matchedCountValue">0</strong></div>
              <div class="stat"><label>降智拦截总数</label><strong id="blockedCountValue">0</strong></div>
              <div class="stat"><label>降智拦截占比</label><strong id="blockedRatioValue">0.00%</strong></div>
              <div class="stat"><label>流式规则命中</label><strong id="matchedStreamingCountValue">0</strong></div>
              <div class="stat"><label>非流式规则命中</label><strong id="matchedNonStreamingCountValue">0</strong></div>
              <div class="stat"><label>流式降智拦截</label><strong id="blockedStreamingCountValue">0</strong></div>
              <div class="stat"><label>非流式降智拦截</label><strong id="blockedNonStreamingCountValue">0</strong></div>
              <div class="stat"><label>流式重试拦截</label><strong id="retryBlockedStreamingCountValue">0</strong></div>
              <div class="stat"><label>非流式重试拦截</label><strong id="retryBlockedNonStreamingCountValue">0</strong></div>
              <div class="stat"><label>续写次数</label><strong id="continuationRecoveryCountValue">0</strong></div>
              <div class="stat"><label>续写成功率</label><strong id="continuationRecoverySuccessRatioValue">0.00%</strong></div>
            </div>
            <p class="footnote" id="statsFootnote">
              如果“当前 Codex Base URL”已经是本机监听地址，就说明当前 Codex 已经被这个 gateway 接管。统计口径按本次 gateway 启动以来累计。
            </p>
          </div>
        </section>

        <section class="card" id="rulesSection">
          <div class="card-inner">
            <h2>拦截规则</h2>
            <form id="configForm">
              <div class="policy-summary">
                <div class="policy-summary-title">当前生效策略</div>
                <strong id="policySummaryValue">正在读取当前策略...</strong>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">命中条件</div>
                <div class="field compact-config-field">
                  <label for="interceptRuleModeSelect">规则模式</label>
                  <select id="interceptRuleModeSelect" name="intercept_rule_mode">
                    <option value="reasoning_tokens">reasoning_tokens 长度（推荐）</option>
                    <option value="final_answer_only_high_xhigh">final answer only（实验，排除 0）</option>
                    <option value="none">不使用 reasoning 规则（直接透传）</option>
                  </select>
                  <div class="hint">不使用 reasoning 规则时，仍可独立启用 Capacity、HTTP 429 与响应超时保护。</div>
                </div>

                <div class="field compact-config-field">
                  <label for="reasoningMatchModeSelect">命中条件来源</label>
                  <select id="reasoningMatchModeSelect" name="reasoning_match_mode">
                    <option value="manual">手动填写 reasoning_equals</option>
                    <option value="formula_518n_minus_2">518*n - 2 规则</option>
                  </select>
                  <div class="hint">518*n - 2 是公式规则，会匹配 516、1034、1552、2070 等所有符合公式的 reasoning_tokens，不只是前三个数字。</div>
                </div>

                <div id="reasoningEqualsField" class="field compact-config-field">
                  <label for="reasoningInput">reasoning_equals（手动模式）</label>
                  <input id="reasoningInput" name="reasoning_equals" type="text" placeholder="例如：516, 1034, 1552" />
                  <div id="reasoningEqualsHint" class="hint">手动模式下多个值用英文逗号或空格分隔；选择 518*n - 2 规则时，这里只保留为回退/参考列表。</div>
                </div>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">命中后处理</div>
                <div class="field rule-mode-field">
                  <div class="inline-toggle rule-mode-toggle">
                    <input id="streamActionStrict502Input" name="stream_action" type="radio" value="strict_502" />
                    <label for="streamActionStrict502Input">标准保护：网关内重试，耗尽后返回 502</label>
                  </div>
                  <div class="inline-toggle rule-mode-toggle">
                    <input id="streamActionContinuationRecoveryInput" name="stream_action" type="radio" value="continuation_recovery" />
                    <label for="streamActionContinuationRecoveryInput">续写恢复：Responses 流式先续写</label>
                  </div>
                  <div class="inline-toggle rule-mode-toggle">
                    <input id="streamActionDisconnectInput" name="stream_action" type="radio" value="disconnect" />
                    <label for="streamActionDisconnectInput">兼容旧行为：已透传时断开连接</label>
                  </div>
                  <div class="hint">续写恢复不是单独的拦截规则；它只改变流式 Responses 命中后的内部动作，命中条件仍由上面的规则模式决定。</div>
                </div>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">重试与范围</div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <label for="guardRetryAttemptsInput">命中后共享内部追加尝试次数</label>
                    <input id="guardRetryAttemptsInput" name="guard_retry_attempts" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="statusCodeInput">最终返回状态码</label>
                    <input id="statusCodeInput" name="non_stream_status_code" type="number" min="100" max="599" />
                  </div>
                </div>
                <div class="hint">reasoning、续写恢复与首个有效输出超时共用这里的次数；六组错误重试各自使用独立次数；Provider Pool 切换另受“每轮切换上限”和“每请求切换上限”约束。0 表示本组保护不做内部追加尝试。</div>
                <div class="field rule-mode-field">
                  <label>拦截范围</label>
                  <div class="inline-toggle rule-mode-toggle">
                    <input id="interceptStreamingInput" name="intercept_streaming" type="checkbox" />
                    <label for="interceptStreamingInput">流式</label>
                  </div>
                  <div class="inline-toggle rule-mode-toggle">
                    <input id="interceptNonStreamingInput" name="intercept_non_streaming" type="checkbox" />
                    <label for="interceptNonStreamingInput">非流式</label>
                  </div>
                  <div class="hint">当前范围：<strong id="interceptModeValue">流式+非流式</strong></div>
                </div>
              </div>

              <div hidden aria-hidden="true">
                <select id="capacityErrorActionSelect" name="capacity_error_action" tabindex="-1">
                  <option value="pass_through">直接透传</option>
                  <option value="return_502">直接返回 502</option>
                  <option value="retry_then_pass_through">重试，耗尽后透传</option>
                  <option value="retry_then_502">重试，耗尽后返回 502</option>
                </select>
                <select id="http429ActionSelect" name="http_429_action" tabindex="-1">
                  <option value="pass_through">直接透传</option>
                  <option value="return_502">直接返回 502</option>
                  <option value="retry_then_pass_through">重试，耗尽后透传</option>
                  <option value="retry_then_502">重试，耗尽后返回 502</option>
                </select>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">错误重试策略</div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="capacityRetryEnabledInput" type="checkbox" role="switch" />
                      <label for="capacityRetryEnabledInput">Capacity</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="capacityRetryMaxRetriesInput">重试次数</label>
                    <input id="capacityRetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="capacityRetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="capacityRetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="http429RetryEnabledInput" type="checkbox" role="switch" />
                      <label for="http429RetryEnabledInput">HTTP 429</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="http429RetryMaxRetriesInput">重试次数</label>
                    <input id="http429RetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="http429RetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="http429RetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="upstreamUnavailableRetryEnabledInput" type="checkbox" role="switch" />
                      <label for="upstreamUnavailableRetryEnabledInput">HTTP 502/503 上游不可用</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="upstreamUnavailableRetryMaxRetriesInput">重试次数</label>
                    <input id="upstreamUnavailableRetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="upstreamUnavailableRetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="upstreamUnavailableRetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="http4xxRetryEnabledInput" type="checkbox" role="switch" />
                      <label for="http4xxRetryEnabledInput">其它 4xx</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="http4xxRetryMaxRetriesInput">重试次数</label>
                    <input id="http4xxRetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="http4xxRetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="http4xxRetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="http5xxRetryEnabledInput" type="checkbox" role="switch" />
                      <label for="http5xxRetryEnabledInput">其它 5xx</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="http5xxRetryMaxRetriesInput">重试次数</label>
                    <input id="http5xxRetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="http5xxRetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="http5xxRetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="setting-row retry-policy-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input id="errorMessageRetryEnabledInput" type="checkbox" role="switch" />
                      <label for="errorMessageRetryEnabledInput">error.message 兜底</label>
                    </div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="errorMessageRetryMaxRetriesInput">重试次数</label>
                    <input id="errorMessageRetryMaxRetriesInput" type="number" min="0" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="errorMessageRetryIntervalMsInput">重试间隔（ms）</label>
                    <input id="errorMessageRetryIntervalMsInput" type="number" min="0" step="1" required />
                  </div>
                </div>
                <div class="hint">六组策略各自使用独立开关、重试次数和间隔；Capacity 优先于状态码，429 优先于其它 4xx，502/503 优先于其它 5xx，error.message 只作为最后兜底。重试耗尽后原样透传最后一次上游响应。</div>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">响应超时保护</div>
                <div class="inline-toggle rule-mode-toggle">
                  <input id="latencyGuardEnabledInput" name="latency_guard.enabled" type="checkbox" />
                  <label for="latencyGuardEnabledInput">启用响应超时保护</label>
                </div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <label for="firstProgressTimeoutMsInput">首个有效输出超时（ms）</label>
                    <input id="firstProgressTimeoutMsInput" name="latency_guard.first_progress_timeout_ms" type="number" min="0" step="1" />
                  </div>
                  <div class="field compact-config-field">
                    <label for="firstProgressActionSelect">首输出超时动作</label>
                    <select id="firstProgressActionSelect" name="latency_guard.first_progress_action">
                      <option value="return_502">直接返回 502</option>
                      <option value="retry_then_502">重试，耗尽后返回 502</option>
                    </select>
                  </div>
                  <div class="field compact-config-field">
                    <label for="totalTimeoutMsInput">请求总 deadline（ms）</label>
                    <input id="totalTimeoutMsInput" name="latency_guard.total_timeout_ms" type="number" min="0" step="1" />
                  </div>
                </div>
                <div class="hint">0 表示单独关闭该阈值；启用后至少填写一个大于 0 的阈值。总 deadline 跨内部重试不重置。</div>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">观测存储与日志</div>
                <div class="field compact-config-field">
                  <label for="observabilityPersistenceModeSelect">analytics 与拦截错误存储方式</label>
                  <select id="observabilityPersistenceModeSelect" name="observability.persistence_mode">
                    <option value="lightweight">只放内存（重启清空）</option>
                    <option value="audit">审计写入硬盘（重启保留）</option>
                  </select>
                  <div class="hint" id="observabilityModeHint"></div>
                </div>

                <div class="setting-group-title">analytics 批量写入</div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <label for="analyticsFlushSampleThresholdInput">攒够样本数</label>
                    <input id="analyticsFlushSampleThresholdInput" type="number" min="1" max="10000" step="1" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="analyticsFlushMegabytesInput">攒够大小（MB）</label>
                    <input id="analyticsFlushMegabytesInput" type="number" min="0.0625" max="128" step="any" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="analyticsFlushSecondsInput">最长等待（秒）</label>
                    <input id="analyticsFlushSecondsInput" type="number" min="0.1" max="60" step="0.1" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="analyticsMemoryMegabytesInput">内存上限（MB）</label>
                    <input id="analyticsMemoryMegabytesInput" type="number" min="1" max="256" step="0.5" required data-observability-audit-control />
                  </div>
                </div>

                <div class="setting-group-title">拦截错误批量写入</div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <label for="interceptErrorsFlushRecordThresholdInput">攒够记录数</label>
                    <input id="interceptErrorsFlushRecordThresholdInput" type="number" min="1" max="1000" step="1" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="interceptErrorsFlushMegabytesInput">攒够大小（MB）</label>
                    <input id="interceptErrorsFlushMegabytesInput" type="number" min="0.015625" max="32" step="any" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="interceptErrorsFlushSecondsInput">最长等待（秒）</label>
                    <input id="interceptErrorsFlushSecondsInput" type="number" min="0.1" max="60" step="0.1" required data-observability-audit-control />
                  </div>
                  <div class="field compact-config-field">
                    <label for="interceptErrorsMemoryMegabytesInput">内存上限（MB）</label>
                    <input id="interceptErrorsMemoryMegabytesInput" type="number" min="0.25" max="64" step="0.25" required data-observability-audit-control />
                  </div>
                </div>

                <div class="setting-group-title">gateway.log 批量写入</div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <label for="logFlushKilobytesInput">攒够大小（KB）</label>
                    <input id="logFlushKilobytesInput" type="number" min="1" max="4096" step="1" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="logFlushSecondsInput">最长等待（秒）</label>
                    <input id="logFlushSecondsInput" type="number" min="0.05" max="10" step="0.05" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="logMaxFileMegabytesInput">单文件上限（MB）</label>
                    <input id="logMaxFileMegabytesInput" type="number" min="0.0625" max="512" step="any" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="logRetentionMegabytesInput">总保留上限（MB）</label>
                    <input id="logRetentionMegabytesInput" type="number" min="0.125" max="2048" step="any" required />
                  </div>
                  <div class="field compact-config-field">
                    <label for="logQueueMegabytesInput">慢盘待写上限（MB）</label>
                    <input id="logQueueMegabytesInput" type="number" min="0.0625" max="64" step="any" required />
                  </div>
                </div>
              </div>

              <div class="inline-toggle rule-mode-toggle">
                <input id="logMatchInput" name="log_match" type="checkbox" />
                <label for="logMatchInput">log_match 命中时写日志</label>
              </div>

              <div class="setting-group">
                <div class="setting-group-title">请求并发</div>
                <div class="setting-row">
                  <div class="field compact-config-field">
                    <div class="retry-policy-switch">
                      <input
                        id="maxConcurrentRequestsEnabledInput"
                        name="max_concurrent_requests_enabled"
                        type="checkbox"
                        role="switch"
                      />
                      <label for="maxConcurrentRequestsEnabledInput">启用并发上限</label>
                    </div>
                    <div class="hint" id="maxConcurrentRequestsHint"></div>
                  </div>
                  <div class="field compact-config-field">
                    <label for="maxConcurrentRequestsInput">允许同时执行的请求数</label>
                    <input
                      id="maxConcurrentRequestsInput"
                      name="max_concurrent_requests"
                      type="number"
                      min="1"
                      max="64"
                      step="1"
                      required
                    />
                    <div class="hint">允许范围 1-64。</div>
                  </div>
                </div>
              </div>

              <div class="field compact-config-field">
                <label for="endpointsInput">高级：endpoints</label>
                <textarea id="endpointsInput" name="endpoints" placeholder="/responses"></textarea>
                <div class="hint">每行一个路径。默认建议同时保留 root 与 /v1 两套路径。</div>
              </div>

              <div class="actions">
                <button class="primary" id="saveButton" type="submit">保存并立即生效</button>
                <button class="secondary" id="restoreButton" type="button">恢复 Codex 原设置并关闭网关</button>
              </div>
            </form>
            <div class="message" id="messageBox"></div>
            <p class="footnote">
              点击“恢复”后，gateway 会停掉，所以这个页面会失联。这是预期行为，不是报错。
            </p>
          </div>
        </section>
        <section class="card wide-card" id="providerPoolSection">
          <div class="card-inner">
            <div class="provider-pool-heading">
              <h2>供应商池</h2>
              <span class="provider-pool-revision" id="providerPoolRevisionValue">配置版本 -</span>
            </div>
            <div class="provider-pool-root-grid">
              <div class="provider-pool-toggle">
                <input id="providerPoolEnabledInput" type="checkbox" />
                <label for="providerPoolEnabledInput">启用供应商池</label>
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolSelectionModeSelect">调度模式</label>
                <select id="providerPoolSelectionModeSelect">
                  <option value="priority_overflow">priority_overflow</option>
                  <option value="weighted_share">weighted_share</option>
                </select>
              </div>
              <div class="provider-pool-toggle">
                <input id="providerPoolFetchEnabledInput" type="checkbox" />
                <label for="providerPoolFetchEnabledInput">启用全局 Fetch 并发</label>
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolFetchLimitInput">全局 Fetch 并发</label>
                <input id="providerPoolFetchLimitInput" type="number" min="1" max="256" step="1" />
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolMaxQueuedRequestsInput">Admission waiter 上限</label>
                <input id="providerPoolMaxQueuedRequestsInput" type="number" min="1" max="${PROVIDER_POOL_MAX_QUEUED_REQUESTS}" step="1" />
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolMaxSwitchesRoundInput">每轮切换上限</label>
                <input id="providerPoolMaxSwitchesRoundInput" type="number" min="0" max="32" step="1" />
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolMaxSwitchesRequestInput">每请求切换上限</label>
                <input id="providerPoolMaxSwitchesRequestInput" type="number" min="0" max="128" step="1" />
              </div>
              <div class="provider-pool-toggle">
                <input id="providerPoolModelRoutingEnabledInput" type="checkbox" />
                <label for="providerPoolModelRoutingEnabledInput">启用模型路由</label>
              </div>
              <div class="provider-pool-toggle">
                <input id="providerPoolCooldownEnabledInput" type="checkbox" />
                <label for="providerPoolCooldownEnabledInput">启用错误冷却</label>
              </div>
              <div class="provider-pool-toggle">
                <input id="providerPoolCircuitBreakerEnabledInput" type="checkbox" />
                <label for="providerPoolCircuitBreakerEnabledInput">启用熔断</label>
              </div>
              <div class="provider-pool-toggle">
                <input id="providerPoolAffinityEnabledInput" type="checkbox" />
                <label for="providerPoolAffinityEnabledInput">启用 Responses Affinity</label>
              </div>
              <div class="provider-pool-field">
                <label for="providerPoolAffinityMaxEntriesInput">Affinity 内存条目上限</label>
                <input id="providerPoolAffinityMaxEntriesInput" type="number" min="1" max="1000000" step="1" />
              </div>
            </div>
            <div class="provider-pool-actions">
              <button class="primary" id="providerPoolAddProviderButton" type="button">添加供应商</button>
              <button class="primary" id="providerPoolSaveButton" type="button">保存供应商池</button>
              <button class="secondary" id="providerPoolRefreshButton" type="button">刷新服务端配置</button>
            </div>
            <div class="message" id="providerPoolMessage" aria-live="polite"></div>
            <div class="provider-pool-editor-list" id="providerPoolProviders"></div>
            <div class="provider-pool-runtime">
              <h3>实时调度</h3>
              <div class="provider-pool-runtime-grid" id="providerPoolRuntimeSummary"></div>
            </div>
            <div class="provider-pool-health">
              <h3>冷却与熔断</h3>
              <div class="provider-pool-health-list" id="providerPoolHealthList"></div>
            </div>
          </div>
        </section>
        <section class="card wide-card" id="logsSection">
          <div class="card-inner">
            <h2>实时日志</h2>
            <div class="request-links-toolbar">
              <div>
                <p class="live-subtitle">实时请求链接</p>
                <p class="live-meta" id="requestLinksMeta" aria-live="polite">正在读取请求链接...</p>
              </div>
            </div>
            <div class="request-links-groups" id="requestLinksTables">
              <section class="request-links-group" data-request-links-group="active" aria-labelledby="requestLinksActiveTitle">
                <div class="request-links-group-heading">
                  <h3 class="request-links-group-title" id="requestLinksActiveTitle">
                    正在请求
                    <span class="request-links-group-count"><strong id="requestLinksActiveCount">0</strong> 条</span>
                  </h3>
                  <p class="request-links-concurrency">
                    当前并发
                    <strong id="requestLinksActiveProxyCount" aria-live="polite">0 / 15</strong>
                  </p>
                </div>
                <div class="request-links-table">
                  <div class="request-links-table-head" aria-hidden="true">
                    <span>请求</span>
                    <span>模型 / 思考强度</span>
                    <span>状态</span>
                    <span>拦截</span>
                    <span>状态码</span>
                    <span>尝试</span>
                    <span>Token 明细</span>
                    <span>输出速率</span>
                    <span>耗时</span>
                  </div>
                  <ol class="request-links-list" id="requestLinksActiveList">
                    <li class="request-link-empty">正在读取请求链接...</li>
                  </ol>
                </div>
              </section>
              <section class="request-links-group" data-request-links-group="queued" aria-labelledby="requestLinksQueuedTitle">
                <div class="request-links-group-heading">
                  <h3 class="request-links-group-title" id="requestLinksQueuedTitle">
                    排队中
                    <span class="request-links-group-count"><strong id="requestLinksQueuedCount">0</strong> 条</span>
                  </h3>
                </div>
                <div class="request-links-table">
                  <div class="queued-request-link-table-head" aria-hidden="true">
                    <span>请求</span>
                    <span>状态</span>
                    <span>位置</span>
                    <span>已等待</span>
                    <span>进入队列时间</span>
                  </div>
                  <ol class="request-links-list" id="requestLinksQueuedList">
                    <li class="request-link-empty">正在读取排队请求...</li>
                  </ol>
                </div>
                <div class="request-links-queue-pagination" aria-label="排队请求分页">
                  <p class="request-links-queue-page-meta" id="requestLinksQueuePageMeta">当前没有排队请求。</p>
                  <button
                    class="request-links-queue-page-button"
                    id="requestLinksQueuePreviousButton"
                    type="button"
                    data-request-links-queue-page="previous"
                    title="查看上一页排队请求"
                    disabled
                  >上一页</button>
                  <button
                    class="request-links-queue-page-button"
                    id="requestLinksQueueNextButton"
                    type="button"
                    data-request-links-queue-page="next"
                    title="查看下一页排队请求"
                    disabled
                  >下一页</button>
                </div>
              </section>
              <section class="request-links-group" data-request-links-group="success" aria-labelledby="requestLinksSuccessTitle">
                <div class="request-links-group-heading">
                  <h3 class="request-links-group-title" id="requestLinksSuccessTitle">
                    成功
                    <span class="request-links-group-count"><strong id="requestLinksSuccessCount">0</strong> 条</span>
                  </h3>
                </div>
                <div class="request-links-table">
                  <div class="request-links-table-head" aria-hidden="true">
                    <span>请求</span>
                    <span>模型 / 思考强度</span>
                    <span>状态</span>
                    <span>拦截</span>
                    <span>状态码</span>
                    <span>尝试</span>
                    <span>Token 明细</span>
                    <span>输出速率</span>
                    <span>耗时</span>
                  </div>
                  <ol class="request-links-list" id="requestLinksSuccessList">
                    <li class="request-link-empty">正在读取请求链接...</li>
                  </ol>
                </div>
              </section>
              <section class="request-links-group" data-request-links-group="failure" aria-labelledby="requestLinksFailureTitle">
                <div class="request-links-group-heading">
                  <h3 class="request-links-group-title" id="requestLinksFailureTitle">
                    失败
                    <span class="request-links-group-count"><strong id="requestLinksFailureCount">0</strong> 条</span>
                  </h3>
                </div>
                <div class="request-links-table">
                  <div class="request-links-table-head" aria-hidden="true">
                    <span>请求</span>
                    <span>模型 / 思考强度</span>
                    <span>状态</span>
                    <span>拦截</span>
                    <span>状态码</span>
                    <span>尝试</span>
                    <span>Token 明细</span>
                    <span>输出速率</span>
                    <span>耗时</span>
                  </div>
                  <ol class="request-links-list" id="requestLinksFailureList">
                    <li class="request-link-empty">正在读取请求链接...</li>
                  </ol>
                </div>
              </section>
            </div>
            <section class="intercept-errors-section" aria-labelledby="interceptErrorsTitle">
              <div class="intercept-errors-heading">
                <h3 id="interceptErrorsTitle">拦截报错</h3>
                <span class="request-links-group-count">最近 7 天 / 最多 2000 条</span>
              </div>
              <p class="intercept-errors-meta" id="interceptErrorsMeta" aria-live="polite">正在读取拦截报错...</p>
              <div class="intercept-errors-list" id="interceptErrorsList">
                <p class="intercept-errors-empty">正在读取拦截报错...</p>
              </div>
            </section>
            <p class="live-subtitle">日志明细</p>
            <p class="live-meta" id="logsMeta">正在读取日志...</p>
            <pre class="log-output" id="logsOutput">正在读取日志...</pre>
          </div>
        </section>

        <dialog class="request-link-dialog" id="requestLinkDetailDialog" aria-labelledby="requestLinkDetailTitle">
          <div class="request-link-dialog-shell">
            <header class="request-link-dialog-header">
              <div class="request-link-dialog-title-wrap">
                <h3 class="request-link-dialog-title" id="requestLinkDetailTitle">请求详情</h3>
                <p class="request-link-dialog-meta" id="requestLinkDetailMeta">正在读取...</p>
              </div>
              <form method="dialog">
                <button class="request-link-dialog-close" type="submit" aria-label="关闭请求详情" title="关闭">×</button>
              </form>
            </header>
            <div class="request-link-detail-body" id="requestLinkDetailBody">
              <p class="request-link-detail-loading">正在读取请求详情...</p>
            </div>
          </div>
        </dialog>

        <section class="card wide-card" id="reasoningBehaviorSection">
          <div class="card-inner">
            <h2>reasoning 行为统计</h2>
            <p class="risk-note" id="reasoningExportMeta">
              统计结果只表示可观测结构信号，用于发现候选异常特征，不代表最终归因，也不证明模型内部没有思考。final answer only / commentary observed 不是互补关系，剩余样本可能是 tool call、reasoning item 或普通 output 组合。516 会被单独观察，但不会在这里被写死为异常结论。
            </p>
            <div class="range-bar reasoning-range-toolbar">
              <div class="field">
                <label for="reasoningDateFromInput">开始日期</label>
                <input id="reasoningDateFromInput" type="date" />
              </div>
              <div class="field">
                <label for="reasoningDateToInput">结束日期</label>
                <input id="reasoningDateToInput" type="date" />
              </div>
              <button class="secondary" id="reasoningRangeTodayButton" type="button">今天</button>
              <button class="secondary" id="reasoningRangeWeekButton" type="button">近 7 天</button>
              <button class="primary" id="reasoningRangeApplyButton" type="button">应用时间段</button>
              <button class="secondary" id="reasoningExportJsonButton" type="button">导出 JSON</button>
              <button class="secondary" id="reasoningExportCsvButton" type="button">导出 CSV</button>
            </div>
            <p class="reasoning-subtitle">特征分析条件</p>
            <div class="range-bar">
              <div class="field">
                <label for="reasoningAnalysisModelFamilyInput">模型家族</label>
                <input id="reasoningAnalysisModelFamilyInput" type="text" value="gpt-5.4,gpt-5.5,gpt-5.6-sol,gpt-5.6-terra,gpt-5.6-luna" />
              </div>
              <div class="field">
                <label for="reasoningAnalysisEffortInput">reasoning.effort</label>
                <input id="reasoningAnalysisEffortInput" type="text" value="minimal,low,medium,high,xhigh,max,ultra" />
              </div>
              <div class="field">
                <label for="reasoningAnalysisTokenInput">reasoning_tokens</label>
                <input id="reasoningAnalysisTokenInput" type="text" value="516" />
              </div>
              <div class="field">
                <label for="reasoningAnalysisFinalOnlySelect">final answer only</label>
                <select id="reasoningAnalysisFinalOnlySelect">
                  <option value="true" selected>是</option>
                  <option value="false">否</option>
                  <option value="any">任意</option>
                </select>
              </div>
              <div class="field">
                <label for="reasoningAnalysisCommentarySelect">commentary observed</label>
                <select id="reasoningAnalysisCommentarySelect">
                  <option value="not_observed" selected>not observed</option>
                  <option value="observed">observed</option>
                  <option value="any">任意</option>
                </select>
              </div>
              <div class="field">
                <label for="reasoningAnalysisStatusSelect">状态</label>
                <select id="reasoningAnalysisStatusSelect">
                  <option value="any" selected>任意</option>
                  <option value="success">成功</option>
                  <option value="blocked">拦截</option>
                  <option value="upstream_failed">上游失败</option>
                  <option value="gateway_rejected">gateway 拒绝</option>
                </select>
              </div>
            </div>
            <div class="actions" style="margin-bottom: 14px;">
              <label class="inline-toggle" for="reasoningAnalysisIncludeRetriesInput">
                <input id="reasoningAnalysisIncludeRetriesInput" type="checkbox" checked />
                <span>包含 gateway 内部重试</span>
              </label>
              <label class="inline-toggle" for="reasoningAnalysisIncludeBlockedInput">
                <input id="reasoningAnalysisIncludeBlockedInput" type="checkbox" checked />
                <span>包含已拦截样本</span>
              </label>
              <button class="primary" id="reasoningAnalyzeButton" type="button">运行特征分析</button>
            </div>
            <div class="stats">
              <div class="stat"><label>analysis_value</label><strong id="reasoningAnalysisValue">-</strong></div>
              <div class="stat"><label>conclusion</label><strong id="reasoningAnalysisConclusion">-</strong></div>
              <div class="stat"><label>候选命中</label><strong id="reasoningAnalysisCandidateSummaryValue">-</strong></div>
              <div class="stat"><label>基线对比</label><span id="reasoningAnalysisBaselineValue">-</span></div>
            </div>
            <p class="reasoning-subtitle">field_coverage</p>
            <div class="table-wrap coverage-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>字段</th>
                    <th>覆盖率</th>
                  </tr>
                </thead>
                <tbody id="reasoningAnalysisCoverageBody">
                  <tr><td colspan="2">尚未运行特征分析</td></tr>
                </tbody>
              </table>
            </div>
            <div class="range-chip-rail">
              <div class="range-chip" id="reasoningExportProgress" hidden>
                <div id="reasoningExportProgressText">后台导出准备中...</div>
                <div class="bar-row" aria-hidden="true"><span id="reasoningExportProgressFill" style="width: 0%;"></span></div>
                <a id="reasoningExportDownloadLink" href="#" target="_blank" rel="noopener noreferrer" hidden>下载导出文件</a>
              </div>
              <div class="range-chip range-status-chip" id="reasoningRangeChip">当前时间窗：默认最近窗口</div>
            </div>
            <div class="stats">
              <div class="stat"><label>样本总数</label><strong id="reasoningTotalSamplesValue">0</strong></div>
              <div class="stat"><label>final answer only</label><strong id="reasoningFinalOnlyRatioValue">0.00%</strong></div>
              <div class="stat"><label>commentary observed</label><strong id="reasoningCommentaryRatioValue">0.00%</strong></div>
              <div class="stat"><label>平均总耗时</label><strong id="reasoningAvgDurationValue">0 ms</strong></div>
              <div class="stat"><label>平均 output TPS</label><strong id="reasoningAvgOutputTpsValue">0</strong></div>
              <div class="stat"><label>平均归一化 TPS</label><strong id="reasoningAvgAdjustedTpsValue">0</strong></div>
            </div>
            <div class="chart-grid">
              <div class="signal-chart" id="reasoningTopTokensChart">暂无 reasoning token 分布</div>
              <div class="signal-chart" id="reasoningOutputTpsChart">暂无 output TPS 分布</div>
            </div>
            <p class="reasoning-subtitle">按模型家族</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>模型家族</th>
                    <th>样本</th>
                    <th>占比</th>
                    <th>final answer only</th>
                    <th>commentary observed</th>
                    <th>平均耗时</th>
                    <th>平均 TPS</th>
                    <th>重复 token</th>
                  </tr>
                </thead>
                <tbody id="reasoningByModelFamilyBody">
                  <tr><td colspan="8">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">按思考等级</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>reasoning.effort</th>
                    <th>样本</th>
                    <th>占比</th>
                    <th>final answer only</th>
                    <th>commentary observed</th>
                    <th>平均耗时</th>
                    <th>归一化 TPS</th>
                    <th>重复 token</th>
                  </tr>
                </thead>
                <tbody id="reasoningByEffortBody">
                  <tr><td colspan="8">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">模型家族 × 思考等级</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>组合</th>
                    <th>样本</th>
                    <th>占比</th>
                    <th>final answer only</th>
                    <th>commentary observed</th>
                    <th>平均耗时</th>
                    <th>平均 TPS</th>
                    <th>重复 token</th>
                  </tr>
                </thead>
                <tbody id="reasoningByFamilyEffortBody">
                  <tr><td colspan="8">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <div class="table-toolbar">
              <p class="reasoning-subtitle">按 reasoning_tokens</p>
              <label class="compact-select" for="reasoningTokenTableLimitSelect">
                显示数量
                <select id="reasoningTokenTableLimitSelect">
                  <option value="10" selected>10</option>
                  <option value="20">20</option>
                  <option value="30">30</option>
                  <option value="50">50</option>
                </select>
              </label>
            </div>
            <div class="table-wrap scroll-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>reasoning_tokens</th>
                    <th>样本</th>
                    <th>final answer only</th>
                    <th>commentary observed</th>
                    <th>平均耗时</th>
                    <th>平均 TPS</th>
                    <th>时序偏差</th>
                    <th>最近出现</th>
                  </tr>
                </thead>
                <tbody id="reasoningByTokenBody">
                  <tr><td colspan="8">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <div class="table-toolbar">
              <p class="reasoning-subtitle">候选特征组合</p>
              <label class="compact-select" for="reasoningCandidatePatternLimitSelect">
                显示数量
                <select id="reasoningCandidatePatternLimitSelect">
                  <option value="10" selected>10</option>
                  <option value="20">20</option>
                  <option value="30">30</option>
                  <option value="50">50</option>
                </select>
              </label>
            </div>
            <div class="table-wrap scroll-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>特征组合</th>
                    <th>样本</th>
                    <th>占比</th>
                    <th>平均耗时</th>
                    <th>平均 TPS</th>
                    <th>时序偏差</th>
                    <th>最近出现</th>
                    <th>状态</th>
                  </tr>
                </thead>
                <tbody id="reasoningCandidatePatternsBody">
                  <tr><td colspan="8">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <div class="table-toolbar">
              <p class="reasoning-subtitle">最近样本</p>
              <label class="compact-select" for="reasoningRecentSamplesLimitSelect">
                显示数量
                <select id="reasoningRecentSamplesLimitSelect">
                  <option value="10" selected>10</option>
                  <option value="20">20</option>
                  <option value="30">30</option>
                  <option value="50">50</option>
                </select>
              </label>
            </div>
            <div class="table-wrap scroll-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>时间</th>
                    <th>路径</th>
                    <th>模型</th>
                    <th>模型家族</th>
                    <th>思考等级</th>
                    <th>reasoning</th>
                    <th>output</th>
                    <th>耗时</th>
                    <th>TPS</th>
                    <th>final answer only</th>
                    <th>commentary observed</th>
                    <th>命中/拦截</th>
                    <th>状态</th>
                  </tr>
                </thead>
                <tbody id="reasoningRecentSamplesBody">
                  <tr><td colspan="13">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </section>

        <section class="card wide-card" id="historicalImportSection">
          <div class="card-inner">
            <h2>历史导入分析</h2>
            <p class="risk-note">
              面向本机 CC Switch、Codex SQLite 日志和 Codex session JSONL 的后台聚合分析。大文件只做摘要和文件级索引，不读取完整 prompt / answer，不进入实时代理链路。
            </p>
            <div class="historical-import-control-stack">
              <button class="primary" id="historicalImportRunButton" type="button">预检并分析</button>
              <div class="range-chip historical-import-status" id="historicalImportProgress" data-progress-active="false">
                <div class="historical-import-status-text" id="historicalImportProgressText">历史导入分析未开始，可以后台慢慢跑，不影响 gateway 正常代理。</div>
                <div class="bar-row" aria-hidden="true"><span id="historicalImportProgressFill" style="width: 0%;"></span></div>
              </div>
            </div>
            <p class="footnote" id="historicalImportSummaryValue">历史导入分析尚无结果。</p>
            <p class="reasoning-subtitle">特征分析大盘</p>
            <div class="stats">
              <div class="stat"><label>analysis_value</label><strong id="historicalImportAnalysisValue">-</strong></div>
              <div class="stat"><label>conclusion</label><strong id="historicalImportAnalysisConclusion">-</strong></div>
              <div class="stat"><label>候选命中</label><strong id="historicalImportCandidateSummaryValue">-</strong></div>
              <div class="stat"><label>基线对比</label><span id="historicalImportBaselineValue">-</span></div>
            </div>
            <p class="reasoning-subtitle">field_coverage</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>字段</th>
                    <th>覆盖率</th>
                  </tr>
                </thead>
                <tbody id="historicalImportCoverageBody">
                  <tr><td colspan="2">历史导入尚未完成预检</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">历史数据源</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>类型</th>
                    <th>状态</th>
                    <th>行/文件数</th>
                    <th>路径</th>
                  </tr>
                </thead>
                <tbody id="historicalImportSourcesBody">
                  <tr><td colspan="4">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">CC Switch 按模型聚合</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>模型</th>
                    <th>请求数</th>
                    <th>成功</th>
                    <th>失败</th>
                    <th>输入 token</th>
                    <th>输出 token</th>
                    <th>平均耗时</th>
                  </tr>
                </thead>
                <tbody id="historicalImportCcModelsBody">
                  <tr><td colspan="7">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">Codex 日志关键词</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>关键词 / 等级</th>
                    <th>次数</th>
                  </tr>
                </thead>
                <tbody id="historicalImportCodexLogsBody">
                  <tr><td colspan="2">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
            <p class="reasoning-subtitle">Codex session 大文件索引</p>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>文件</th>
                    <th>大小</th>
                    <th>修改时间</th>
                  </tr>
                </thead>
                <tbody id="historicalImportSessionsBody">
                  <tr><td colspan="3">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </section>

        <section class="card wide-card" id="modelSection">
          <div class="card-inner">
            <h2>模型家族一致性（被动探针）</h2>
            <p class="risk-note">
              本地模型表示本机配置或请求声明；上游模型表示上游自报。声明一致不等于已证明真实运行一致。
              声明一致率只按拿到上游声明的样本计算，未声明样本不会计入分母。
              400K 家族异常只表示行为上疑似不符合 1M 家族。单请求模型漂移与疑似请求内重建/重试都按高风险展示，
              但仍然只能基于响应信号推断，不能直接确认缓存重建。
            </p>
            <div class="stats">
              <div class="stat"><label>声明一致率</label><strong id="modelMatchRatioValue">0.00%</strong></div>
              <div class="stat"><label>声明不一致次数</label><strong id="modelMismatchCountValue">0</strong></div>
              <div class="stat"><label>400K 家族异常</label><strong id="lowContextFamilyCountValue">0</strong></div>
              <div class="stat"><label>单请求模型漂移</label><strong id="modelDriftCountValue">0</strong></div>
              <div class="stat"><label>指纹漂移次数</label><strong id="fingerprintDriftCountValue">0</strong></div>
              <div class="stat"><label>疑似请求内重建/重试</label><strong id="rebuildSuspectedCountValue">0</strong></div>
            </div>
            <h2 style="margin-top: 18px;">最近可疑样本</h2>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>时间</th>
                    <th>路径</th>
                    <th>本地期望</th>
                    <th>上游声明</th>
                    <th>流式声明</th>
                    <th>首个模型</th>
                    <th>最后模型</th>
                    <th>模型集合</th>
                    <th>指纹集合</th>
                    <th>异常类型</th>
                    <th>可信度</th>
                    <th>日志证据</th>
                  </tr>
                </thead>
                <tbody id="suspiciousSamplesBody">
                  <tr><td colspan="12">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </section>

        <section class="card wide-card" id="probeSection">
          <div class="card-inner">
            <h2>主动探针</h2>
            <p class="risk-note">
              主动探针只验证声明契约。warning 代表辅助异常，不代表硬违约；violation
              也不代表已经识别出真实底层模型，transport_error 不计入违约。
            </p>
            <div class="stats">
              <div class="stat"><label>主动探针状态</label><strong id="probeEnabledValue">-</strong></div>
              <div class="stat"><label>最近目标模型</label><span id="probeTargetModelValue">-</span></div>
              <div class="stat"><label>最近一次运行</label><span id="probeLastRunValue">-</span></div>
              <div class="stat"><label>通过次数</label><strong id="probePassCountValue">0</strong></div>
              <div class="stat"><label>warning 次数</label><strong id="probeWarningCountValue">0</strong></div>
              <div class="stat"><label>违约次数</label><strong id="probeViolationCountValue">0</strong></div>
              <div class="stat"><label>传输错误</label><strong id="probeTransportErrorCountValue">0</strong></div>
              <div class="stat">
                <div class="probe-control-card">
                  <p class="probe-control-title">主动探针控制</p>
                  <div class="probe-control-grid">
                    <div class="probe-control-side">
                      <div class="field">
                        <label>探测目标模型</label>
                        <div class="checkbox-group">
                          <label class="checkbox-chip" for="probeTargetFamily54Input">
                            <input id="probeTargetFamily54Input" type="checkbox" />
                            <span>gpt-5.4</span>
                          </label>
                          <label class="checkbox-chip" for="probeTargetFamily55Input">
                            <input id="probeTargetFamily55Input" type="checkbox" />
                            <span>gpt-5.5</span>
                          </label>
                          <label class="checkbox-chip" for="probeTargetFamily56SolInput">
                            <input id="probeTargetFamily56SolInput" type="checkbox" />
                            <span>gpt-5.6-sol</span>
                          </label>
                          <label class="checkbox-chip" for="probeTargetFamily56TerraInput">
                            <input id="probeTargetFamily56TerraInput" type="checkbox" />
                            <span>gpt-5.6-terra</span>
                          </label>
                          <label class="checkbox-chip" for="probeTargetFamily56LunaInput">
                            <input id="probeTargetFamily56LunaInput" type="checkbox" />
                            <span>gpt-5.6-luna</span>
                          </label>
                        </div>
                      </div>
                      <div class="inline-toggle">
                        <input id="probeAutoEnabledInput" type="checkbox" />
                        <label for="probeAutoEnabledInput">开启自动探测</label>
                      </div>
                    </div>
                    <div class="probe-control-side actions-side">
                      <div class="field compact-field">
                        <label for="probeIntervalMinutesInput">探测频率（分钟）</label>
                        <input id="probeIntervalMinutesInput" type="number" min="1" step="1" />
                      </div>
                      <div class="probe-control-action">
                        <button class="primary" id="probeRunButton" type="button">现在探测一次</button>
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </div>
            <h2 style="margin-top: 18px;">最近主动探针样本</h2>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>时间</th>
                    <th>探针类型</th>
                    <th>目标模型</th>
                    <th>endpoint</th>
                    <th>结果</th>
                    <th>结果类型</th>
                    <th>可信度</th>
                    <th>状态码</th>
                    <th>耗时</th>
                    <th>上游模型</th>
                    <th>指纹集合</th>
                    <th>日志证据</th>
                  </tr>
                </thead>
                <tbody id="probeSamplesBody">
                  <tr><td colspan="12">暂无数据</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </section>
      </div>
    </div>
    <button class="theme-toggle" id="themeToggleButton" type="button" aria-label="切换深浅色模式">
      <span class="theme-toggle-icon" id="themeToggleIcon">☾</span>
      <span id="themeToggleText">深色模式</span>
    </button>

    <script>
      const ui = ${JSON.stringify(uiConfig)};
      const refs = {
        form: document.getElementById('configForm'),
        reasoningInput: document.getElementById('reasoningInput'),
        reasoningEqualsField: document.getElementById('reasoningEqualsField'),
        reasoningEqualsHint: document.getElementById('reasoningEqualsHint'),
        reasoningMatchModeSelect: document.getElementById('reasoningMatchModeSelect'),
        interceptRuleModeSelect: document.getElementById('interceptRuleModeSelect'),
        interceptStreamingInput: document.getElementById('interceptStreamingInput'),
        interceptNonStreamingInput: document.getElementById('interceptNonStreamingInput'),
        interceptModeValue: document.getElementById('interceptModeValue'),
        policySummaryValue: document.getElementById('policySummaryValue'),
        streamActionStrict502Input: document.getElementById('streamActionStrict502Input'),
        streamActionDisconnectInput: document.getElementById('streamActionDisconnectInput'),
        streamActionContinuationRecoveryInput: document.getElementById('streamActionContinuationRecoveryInput'),
        endpointsInput: document.getElementById('endpointsInput'),
        maxConcurrentRequestsEnabledInput: document.getElementById('maxConcurrentRequestsEnabledInput'),
        maxConcurrentRequestsInput: document.getElementById('maxConcurrentRequestsInput'),
        maxConcurrentRequestsHint: document.getElementById('maxConcurrentRequestsHint'),
        statusCodeInput: document.getElementById('statusCodeInput'),
        guardRetryAttemptsInput: document.getElementById('guardRetryAttemptsInput'),
        capacityErrorActionSelect: document.getElementById('capacityErrorActionSelect'),
        http429ActionSelect: document.getElementById('http429ActionSelect'),
        capacityRetryEnabledInput: document.getElementById('capacityRetryEnabledInput'),
        capacityRetryMaxRetriesInput: document.getElementById('capacityRetryMaxRetriesInput'),
        capacityRetryIntervalMsInput: document.getElementById('capacityRetryIntervalMsInput'),
        http429RetryEnabledInput: document.getElementById('http429RetryEnabledInput'),
        http429RetryMaxRetriesInput: document.getElementById('http429RetryMaxRetriesInput'),
        http429RetryIntervalMsInput: document.getElementById('http429RetryIntervalMsInput'),
        upstreamUnavailableRetryEnabledInput: document.getElementById('upstreamUnavailableRetryEnabledInput'),
        upstreamUnavailableRetryMaxRetriesInput: document.getElementById('upstreamUnavailableRetryMaxRetriesInput'),
        upstreamUnavailableRetryIntervalMsInput: document.getElementById('upstreamUnavailableRetryIntervalMsInput'),
        http4xxRetryEnabledInput: document.getElementById('http4xxRetryEnabledInput'),
        http4xxRetryMaxRetriesInput: document.getElementById('http4xxRetryMaxRetriesInput'),
        http4xxRetryIntervalMsInput: document.getElementById('http4xxRetryIntervalMsInput'),
        http5xxRetryEnabledInput: document.getElementById('http5xxRetryEnabledInput'),
        http5xxRetryMaxRetriesInput: document.getElementById('http5xxRetryMaxRetriesInput'),
        http5xxRetryIntervalMsInput: document.getElementById('http5xxRetryIntervalMsInput'),
        errorMessageRetryEnabledInput: document.getElementById('errorMessageRetryEnabledInput'),
        errorMessageRetryMaxRetriesInput: document.getElementById('errorMessageRetryMaxRetriesInput'),
        errorMessageRetryIntervalMsInput: document.getElementById('errorMessageRetryIntervalMsInput'),
        latencyGuardEnabledInput: document.getElementById('latencyGuardEnabledInput'),
        firstProgressTimeoutMsInput: document.getElementById('firstProgressTimeoutMsInput'),
        firstProgressActionSelect: document.getElementById('firstProgressActionSelect'),
        totalTimeoutMsInput: document.getElementById('totalTimeoutMsInput'),
        logMatchInput: document.getElementById('logMatchInput'),
        observabilityPersistenceModeSelect: document.getElementById('observabilityPersistenceModeSelect'),
        observabilityModeHint: document.getElementById('observabilityModeHint'),
        analyticsFlushSampleThresholdInput: document.getElementById('analyticsFlushSampleThresholdInput'),
        analyticsFlushMegabytesInput: document.getElementById('analyticsFlushMegabytesInput'),
        analyticsFlushSecondsInput: document.getElementById('analyticsFlushSecondsInput'),
        analyticsMemoryMegabytesInput: document.getElementById('analyticsMemoryMegabytesInput'),
        interceptErrorsFlushRecordThresholdInput: document.getElementById('interceptErrorsFlushRecordThresholdInput'),
        interceptErrorsFlushMegabytesInput: document.getElementById('interceptErrorsFlushMegabytesInput'),
        interceptErrorsFlushSecondsInput: document.getElementById('interceptErrorsFlushSecondsInput'),
        interceptErrorsMemoryMegabytesInput: document.getElementById('interceptErrorsMemoryMegabytesInput'),
        logFlushKilobytesInput: document.getElementById('logFlushKilobytesInput'),
        logFlushSecondsInput: document.getElementById('logFlushSecondsInput'),
        logMaxFileMegabytesInput: document.getElementById('logMaxFileMegabytesInput'),
        logRetentionMegabytesInput: document.getElementById('logRetentionMegabytesInput'),
        logQueueMegabytesInput: document.getElementById('logQueueMegabytesInput'),
        probeTargetFamily54Input: document.getElementById('probeTargetFamily54Input'),
        probeTargetFamily55Input: document.getElementById('probeTargetFamily55Input'),
        probeTargetFamily56SolInput: document.getElementById('probeTargetFamily56SolInput'),
        probeTargetFamily56TerraInput: document.getElementById('probeTargetFamily56TerraInput'),
        probeTargetFamily56LunaInput: document.getElementById('probeTargetFamily56LunaInput'),
        probeAutoEnabledInput: document.getElementById('probeAutoEnabledInput'),
        probeIntervalMinutesInput: document.getElementById('probeIntervalMinutesInput'),
        saveButton: document.getElementById('saveButton'),
        probeRunButton: document.getElementById('probeRunButton'),
        restoreButton: document.getElementById('restoreButton'),
        messageBox: document.getElementById('messageBox'),
        providerPoolEnabledInput: document.getElementById('providerPoolEnabledInput'),
        providerPoolSelectionModeSelect: document.getElementById('providerPoolSelectionModeSelect'),
        providerPoolFetchEnabledInput: document.getElementById('providerPoolFetchEnabledInput'),
        providerPoolFetchLimitInput: document.getElementById('providerPoolFetchLimitInput'),
        providerPoolMaxQueuedRequestsInput: document.getElementById('providerPoolMaxQueuedRequestsInput'),
        providerPoolMaxSwitchesRoundInput: document.getElementById('providerPoolMaxSwitchesRoundInput'),
        providerPoolMaxSwitchesRequestInput: document.getElementById('providerPoolMaxSwitchesRequestInput'),
        providerPoolModelRoutingEnabledInput: document.getElementById('providerPoolModelRoutingEnabledInput'),
        providerPoolCooldownEnabledInput: document.getElementById('providerPoolCooldownEnabledInput'),
        providerPoolCircuitBreakerEnabledInput: document.getElementById('providerPoolCircuitBreakerEnabledInput'),
        providerPoolAffinityEnabledInput: document.getElementById('providerPoolAffinityEnabledInput'),
        providerPoolAffinityMaxEntriesInput: document.getElementById('providerPoolAffinityMaxEntriesInput'),
        providerPoolAddProviderButton: document.getElementById('providerPoolAddProviderButton'),
        providerPoolSaveButton: document.getElementById('providerPoolSaveButton'),
        providerPoolRefreshButton: document.getElementById('providerPoolRefreshButton'),
        providerPoolMessage: document.getElementById('providerPoolMessage'),
        providerPoolRevisionValue: document.getElementById('providerPoolRevisionValue'),
        providerPoolProviders: document.getElementById('providerPoolProviders'),
        providerPoolRuntimeSummary: document.getElementById('providerPoolRuntimeSummary'),
        providerPoolHealthList: document.getElementById('providerPoolHealthList'),
        listenValue: document.getElementById('listenValue'),
        upstreamValue: document.getElementById('upstreamValue'),
        providerValue: document.getElementById('providerValue'),
        codexBaseUrlValue: document.getElementById('codexBaseUrlValue'),
        configPathValue: document.getElementById('configPathValue'),
        backupPathValue: document.getElementById('backupPathValue'),
        startedAtValue: document.getElementById('startedAtValue'),
        proxyRequestCountValue: document.getElementById('proxyRequestCountValue'),
        inspectedCountValue: document.getElementById('inspectedCountValue'),
        matchedCountValue: document.getElementById('matchedCountValue'),
        blockedCountValue: document.getElementById('blockedCountValue'),
        blockedRatioValue: document.getElementById('blockedRatioValue'),
        matchedStreamingCountValue: document.getElementById('matchedStreamingCountValue'),
        matchedNonStreamingCountValue: document.getElementById('matchedNonStreamingCountValue'),
        blockedStreamingCountValue: document.getElementById('blockedStreamingCountValue'),
        blockedNonStreamingCountValue: document.getElementById('blockedNonStreamingCountValue'),
        retryBlockedStreamingCountValue: document.getElementById('retryBlockedStreamingCountValue'),
        retryBlockedNonStreamingCountValue: document.getElementById('retryBlockedNonStreamingCountValue'),
        continuationRecoveryCountValue: document.getElementById('continuationRecoveryCountValue'),
        continuationRecoverySuccessRatioValue: document.getElementById('continuationRecoverySuccessRatioValue'),
        modelMatchRatioValue: document.getElementById('modelMatchRatioValue'),
        modelMismatchCountValue: document.getElementById('modelMismatchCountValue'),
        lowContextFamilyCountValue: document.getElementById('lowContextFamilyCountValue'),
        modelDriftCountValue: document.getElementById('modelDriftCountValue'),
        fingerprintDriftCountValue: document.getElementById('fingerprintDriftCountValue'),
        rebuildSuspectedCountValue: document.getElementById('rebuildSuspectedCountValue'),
        probeEnabledValue: document.getElementById('probeEnabledValue'),
        probeTargetModelValue: document.getElementById('probeTargetModelValue'),
        probeLastRunValue: document.getElementById('probeLastRunValue'),
        probePassCountValue: document.getElementById('probePassCountValue'),
        probeWarningCountValue: document.getElementById('probeWarningCountValue'),
        probeViolationCountValue: document.getElementById('probeViolationCountValue'),
        probeTransportErrorCountValue: document.getElementById('probeTransportErrorCountValue'),
        probeSamplesBody: document.getElementById('probeSamplesBody'),
        suspiciousSamplesBody: document.getElementById('suspiciousSamplesBody'),
        reasoningExportJsonButton: document.getElementById('reasoningExportJsonButton'),
        reasoningExportCsvButton: document.getElementById('reasoningExportCsvButton'),
        reasoningExportProgress: document.getElementById('reasoningExportProgress'),
        reasoningExportProgressFill: document.getElementById('reasoningExportProgressFill'),
        reasoningExportProgressText: document.getElementById('reasoningExportProgressText'),
        reasoningExportDownloadLink: document.getElementById('reasoningExportDownloadLink'),
        reasoningRangeTodayButton: document.getElementById('reasoningRangeTodayButton'),
        reasoningRangeWeekButton: document.getElementById('reasoningRangeWeekButton'),
        reasoningRangeApplyButton: document.getElementById('reasoningRangeApplyButton'),
        reasoningDateFromInput: document.getElementById('reasoningDateFromInput'),
        reasoningDateToInput: document.getElementById('reasoningDateToInput'),
        reasoningTotalSamplesValue: document.getElementById('reasoningTotalSamplesValue'),
        reasoningFinalOnlyRatioValue: document.getElementById('reasoningFinalOnlyRatioValue'),
        reasoningCommentaryRatioValue: document.getElementById('reasoningCommentaryRatioValue'),
        reasoningAvgDurationValue: document.getElementById('reasoningAvgDurationValue'),
        reasoningAvgOutputTpsValue: document.getElementById('reasoningAvgOutputTpsValue'),
        reasoningAvgAdjustedTpsValue: document.getElementById('reasoningAvgAdjustedTpsValue'),
        reasoningExportMeta: document.getElementById('reasoningExportMeta'),
        reasoningRangeChip: document.getElementById('reasoningRangeChip'),
        reasoningTopTokensChart: document.getElementById('reasoningTopTokensChart'),
        reasoningOutputTpsChart: document.getElementById('reasoningOutputTpsChart'),
        reasoningByModelFamilyBody: document.getElementById('reasoningByModelFamilyBody'),
        reasoningByEffortBody: document.getElementById('reasoningByEffortBody'),
        reasoningByFamilyEffortBody: document.getElementById('reasoningByFamilyEffortBody'),
        reasoningTokenTableLimitSelect: document.getElementById('reasoningTokenTableLimitSelect'),
        reasoningCandidatePatternLimitSelect: document.getElementById('reasoningCandidatePatternLimitSelect'),
        reasoningRecentSamplesLimitSelect: document.getElementById('reasoningRecentSamplesLimitSelect'),
        reasoningByTokenBody: document.getElementById('reasoningByTokenBody'),
        reasoningCandidatePatternsBody: document.getElementById('reasoningCandidatePatternsBody'),
        reasoningRecentSamplesBody: document.getElementById('reasoningRecentSamplesBody'),
        reasoningAnalysisModelFamilyInput: document.getElementById('reasoningAnalysisModelFamilyInput'),
        reasoningAnalysisEffortInput: document.getElementById('reasoningAnalysisEffortInput'),
        reasoningAnalysisTokenInput: document.getElementById('reasoningAnalysisTokenInput'),
        reasoningAnalysisFinalOnlySelect: document.getElementById('reasoningAnalysisFinalOnlySelect'),
        reasoningAnalysisCommentarySelect: document.getElementById('reasoningAnalysisCommentarySelect'),
        reasoningAnalysisStatusSelect: document.getElementById('reasoningAnalysisStatusSelect'),
        reasoningAnalysisIncludeRetriesInput: document.getElementById('reasoningAnalysisIncludeRetriesInput'),
        reasoningAnalysisIncludeBlockedInput: document.getElementById('reasoningAnalysisIncludeBlockedInput'),
        reasoningAnalyzeButton: document.getElementById('reasoningAnalyzeButton'),
        reasoningAnalysisValue: document.getElementById('reasoningAnalysisValue'),
        reasoningAnalysisConclusion: document.getElementById('reasoningAnalysisConclusion'),
        reasoningAnalysisCoverageBody: document.getElementById('reasoningAnalysisCoverageBody'),
        reasoningAnalysisCandidateSummaryValue: document.getElementById('reasoningAnalysisCandidateSummaryValue'),
        reasoningAnalysisBaselineValue: document.getElementById('reasoningAnalysisBaselineValue'),
        historicalImportRunButton: document.getElementById('historicalImportRunButton'),
        historicalImportProgress: document.getElementById('historicalImportProgress'),
        historicalImportProgressFill: document.getElementById('historicalImportProgressFill'),
        historicalImportProgressText: document.getElementById('historicalImportProgressText'),
        historicalImportSummaryValue: document.getElementById('historicalImportSummaryValue'),
        historicalImportAnalysisValue: document.getElementById('historicalImportAnalysisValue'),
        historicalImportAnalysisConclusion: document.getElementById('historicalImportAnalysisConclusion'),
        historicalImportCoverageBody: document.getElementById('historicalImportCoverageBody'),
        historicalImportCandidateSummaryValue: document.getElementById('historicalImportCandidateSummaryValue'),
        historicalImportBaselineValue: document.getElementById('historicalImportBaselineValue'),
        historicalImportSourcesBody: document.getElementById('historicalImportSourcesBody'),
        historicalImportCcModelsBody: document.getElementById('historicalImportCcModelsBody'),
        historicalImportCodexLogsBody: document.getElementById('historicalImportCodexLogsBody'),
        historicalImportSessionsBody: document.getElementById('historicalImportSessionsBody'),
        statsFootnote: document.getElementById('statsFootnote'),
        requestLinksMeta: document.getElementById('requestLinksMeta'),
        requestLinksTables: document.getElementById('requestLinksTables'),
        requestLinksActiveList: document.getElementById('requestLinksActiveList'),
        requestLinksSuccessList: document.getElementById('requestLinksSuccessList'),
        requestLinksFailureList: document.getElementById('requestLinksFailureList'),
        requestLinksQueuedList: document.getElementById('requestLinksQueuedList'),
        requestLinksActiveCount: document.getElementById('requestLinksActiveCount'),
        requestLinksSuccessCount: document.getElementById('requestLinksSuccessCount'),
        requestLinksFailureCount: document.getElementById('requestLinksFailureCount'),
        requestLinksQueuedCount: document.getElementById('requestLinksQueuedCount'),
        requestLinksActiveProxyCount: document.getElementById('requestLinksActiveProxyCount'),
        requestLinksQueuePageMeta: document.getElementById('requestLinksQueuePageMeta'),
        requestLinksQueuePreviousButton: document.getElementById('requestLinksQueuePreviousButton'),
        requestLinksQueueNextButton: document.getElementById('requestLinksQueueNextButton'),
        interceptErrorsMeta: document.getElementById('interceptErrorsMeta'),
        interceptErrorsList: document.getElementById('interceptErrorsList'),
        requestLinkDetailDialog: document.getElementById('requestLinkDetailDialog'),
        requestLinkDetailTitle: document.getElementById('requestLinkDetailTitle'),
        requestLinkDetailMeta: document.getElementById('requestLinkDetailMeta'),
        requestLinkDetailBody: document.getElementById('requestLinkDetailBody'),
        logsMeta: document.getElementById('logsMeta'),
        logsOutput: document.getElementById('logsOutput'),
        themeToggleButton: document.getElementById('themeToggleButton'),
        themeToggleIcon: document.getElementById('themeToggleIcon'),
        themeToggleText: document.getElementById('themeToggleText'),
      };
      const themeStorageKey = 'codexRetryGatewayTheme';
      let hasLoadedForm = false;
      let providerPoolDraft = null;
      let providerPoolRevision = null;
      let providerPoolDirty = false;
      let providerPoolCredentialStates = new WeakMap();
      let providerPoolPersistedProviderIds = new Set();
      let providerPoolPersistedAccountKeys = new Set();
      let providerPoolPersistedRouteKeys = new Set();
      let providerPoolNewIdSequence = 1;
      let lastLogSeq = 0;
      let lastGatewayStartedAt = null;
      let logsNeedFullReload = false;
      let pollTimer = null;
      let historicalRefreshTimer = null;
      let livePollInFlight = false;
      let historicalRefreshInFlight = false;
      let stoppedByRestore = false;
      let reloadingForGatewayRestart = false;
      let suspiciousSamplesSignature = '';
      let probeSamplesSignature = '';
      let reasoningBehaviorDateFrom = null;
      let reasoningBehaviorDateTo = null;
      let latestReasoningTokenRows = [];
      let latestReasoningCandidatePatternRows = [];
      let latestReasoningRecentSampleRows = [];
      let reasoningExportPollTimer = null;
      let historicalImportPollTimer = null;
      let openRequestLinkDetailSeq = null;
      let requestLinkDetailLoadSequence = 0;
      const requestLinksQueuePageSize = 100;
      let requestLinksQueueOffset = 0;
      let requestLinksQueueLimit = requestLinksQueuePageSize;
      const openSuspiciousEvidenceSampleKeys = new Set();
      const openProbeEvidenceSampleKeys = new Set();
      const openInterceptErrorGroupKeys = new Set();
      const latestInterceptErrorGroups = new Map();

      function applyTheme(theme) {
        const nextTheme = theme === 'dark' ? 'dark' : 'light';
        const themeRoot = document.documentElement || document.body;
        if (themeRoot?.dataset) {
          themeRoot.dataset.theme = nextTheme;
        }
        if (refs.themeToggleIcon) {
          refs.themeToggleIcon.textContent = nextTheme === 'dark' ? '☀' : '☾';
        }
        if (refs.themeToggleText) {
          refs.themeToggleText.textContent = nextTheme === 'dark' ? '浅色模式' : '深色模式';
        }
        if (refs.themeToggleButton) {
          refs.themeToggleButton.setAttribute(
            'aria-label',
            nextTheme === 'dark' ? '切换到浅色模式' : '切换到深色模式',
          );
        }
      }

      function getStoredTheme() {
        try {
          return window.localStorage.getItem(themeStorageKey);
        } catch {
          return null;
        }
      }

      function storeTheme(theme) {
        try {
          window.localStorage.setItem(themeStorageKey, theme);
        } catch {
          // 浏览器禁用本地存储时，当前页面仍可正常切换主题。
        }
      }

      function toggleTheme() {
        const themeRoot = document.documentElement || document.body;
        const currentTheme = themeRoot?.dataset?.theme === 'dark' ? 'dark' : 'light';
        const nextTheme = currentTheme === 'dark' ? 'light' : 'dark';
        applyTheme(nextTheme);
        storeTheme(nextTheme);
      }

      function buildProbeSampleKey(sample) {
        return JSON.stringify({
          scope: 'probe',
          ts: sample?.ts || '',
          probe_type: sample?.probe_type || '',
          target_model: sample?.target_model || '',
          endpoint_path: sample?.endpoint_path || '',
          result: sample?.result || '',
          result_type: sample?.result_type || '',
        });
      }

      function setMessage(text, tone) {
        refs.messageBox.textContent = text || '';
        refs.messageBox.dataset.tone = tone || '';
      }

      function setProviderPoolMessage(text, tone) {
        refs.providerPoolMessage.textContent = text || '';
        refs.providerPoolMessage.dataset.tone = tone || '';
      }

      function cloneProviderPoolUiValue(value) {
        return JSON.parse(JSON.stringify(value));
      }

      function providerPoolAccountKey(providerId, accountId) {
        return String(providerId || '') + '/' + String(accountId || '');
      }

      function providerPoolRouteKey(providerId, routeId) {
        return String(providerId || '') + '/' + String(routeId || '');
      }

      function markProviderPoolDirty() {
        providerPoolDirty = true;
        refs.providerPoolRevisionValue.textContent =
          '配置版本 ' + String(providerPoolRevision ?? '-') + ' · 有未保存修改';
      }

      function createProviderPoolField(labelText, control, options = {}) {
        const field = document.createElement('div');
        field.className = 'provider-pool-field' + (options.spanAll ? ' provider-pool-span-all' : '');
        const label = document.createElement('label');
        label.textContent = labelText;
        const controlId = 'providerPoolDynamicControl' + String(providerPoolNewIdSequence++);
        control.id = controlId;
        label.htmlFor = controlId;
        field.append(label, control);
        if (options.note) {
          const note = document.createElement('span');
          note.className = 'hint';
          note.textContent = options.note;
          field.appendChild(note);
        }
        return field;
      }

      function createProviderPoolInput(attributeName, fieldName, value, options = {}) {
        const input = document.createElement('input');
        input.type = options.type || 'text';
        input.setAttribute(attributeName, fieldName);
        input.value = value === null || value === undefined ? '' : String(value);
        if (options.readOnly) input.readOnly = true;
        if (options.min !== undefined) input.min = String(options.min);
        if (options.max !== undefined) input.max = String(options.max);
        if (options.step !== undefined) input.step = String(options.step);
        if (options.autocomplete) input.autocomplete = options.autocomplete;
        return input;
      }

      function createProviderPoolSelect(attributeName, fieldName, value, choices) {
        const select = document.createElement('select');
        select.setAttribute(attributeName, fieldName);
        for (const choice of choices) {
          const option = document.createElement('option');
          option.value = choice.value;
          option.textContent = choice.label;
          select.appendChild(option);
        }
        select.value = String(value ?? choices[0]?.value ?? '');
        return select;
      }

      function createProviderPoolToggle(attributeName, fieldName, labelText, checked) {
        const wrapper = document.createElement('div');
        wrapper.className = 'provider-pool-toggle';
        const input = document.createElement('input');
        input.type = 'checkbox';
        input.checked = Boolean(checked);
        input.setAttribute(attributeName, fieldName);
        const controlId = 'providerPoolDynamicToggle' + String(providerPoolNewIdSequence++);
        input.id = controlId;
        const label = document.createElement('label');
        label.htmlFor = controlId;
        label.textContent = labelText;
        wrapper.append(input, label);
        return wrapper;
      }

      function createProviderPoolActionButton(label, action, tone = 'secondary') {
        const button = document.createElement('button');
        button.type = 'button';
        button.className = tone;
        button.setAttribute('data-action', action);
        button.textContent = label;
        return button;
      }

      function providerPoolNumericValue(value) {
        const parsed = Number.parseInt(String(value), 10);
        return Number.isSafeInteger(parsed) ? parsed : null;
      }

      function createProviderPoolAccountEditor(provider, account, providerIndex, accountIndex) {
        const editor = document.createElement('div');
        editor.className = 'account-editor';
        editor.setAttribute('data-account-editor', '');
        editor.setAttribute('data-account-id', String(account.id || ''));
        editor.dataset.providerIndex = String(providerIndex);
        editor.dataset.accountIndex = String(accountIndex);
        const grid = document.createElement('div');
        grid.className = 'account-editor-grid';
        const accountKey = providerPoolAccountKey(provider.id, account.id);
        const persisted = providerPoolPersistedAccountKeys.has(accountKey);
        grid.append(
          createProviderPoolField(
            '账号 ID',
            createProviderPoolInput('data-account-field', 'id', account.id, { readOnly: persisted }),
          ),
          createProviderPoolField(
            '账号名称',
            createProviderPoolInput('data-account-field', 'name', account.name),
          ),
          createProviderPoolToggle('data-account-field', 'enabled', '启用账号', account.enabled !== false),
          createProviderPoolField(
            '账号并发',
            createProviderPoolInput('data-account-field', 'max_concurrency', account.max_concurrency, {
              type: 'number', min: 1, max: 256, step: 1,
            }),
          ),
          createProviderPoolField(
            'State Scope ID',
            createProviderPoolInput('data-account-field', 'state_scope_id', account.state_scope_id),
          ),
        );
        const credentialState = providerPoolCredentialStates.get(account) || {
          op: persisted ? 'keep' : 'replace',
          value: '',
        };
        providerPoolCredentialStates.set(account, credentialState);
        const credentialChoices = persisted
          ? [
              { value: 'keep', label: '保留现有密钥' },
              { value: 'replace', label: '替换密钥' },
              { value: 'clear', label: '清除密钥' },
            ]
          : [
              { value: 'replace', label: '设置新密钥' },
              { value: 'clear', label: '保持未配置' },
            ];
        const credentialOp = createProviderPoolSelect(
          'data-account-field',
          'credential_op',
          credentialState.op,
          credentialChoices,
        );
        const credentialValue = createProviderPoolInput(
          'data-account-field',
          'credential_value',
          credentialState.value,
          { type: 'password', autocomplete: 'new-password' },
        );
        credentialValue.disabled = credentialState.op !== 'replace';
        grid.append(
          createProviderPoolField(
            '密钥操作',
            credentialOp,
            {
              note: account.credential_configured
                ? '已配置 ' + String(account.credential_preview || '')
                : '当前未配置',
            },
          ),
          createProviderPoolField('密钥值', credentialValue),
        );
        const actions = document.createElement('div');
        actions.className = 'provider-pool-inline-actions provider-pool-span-all';
        actions.appendChild(createProviderPoolActionButton('删除账号', 'remove-account'));
        grid.appendChild(actions);
        editor.appendChild(grid);
        return editor;
      }

      function createProviderPoolRouteEditor(provider, route, providerIndex, routeIndex) {
        const editor = document.createElement('div');
        editor.className = 'route-editor';
        editor.setAttribute('data-route-editor', '');
        editor.setAttribute('data-route-id', String(route.id || ''));
        editor.dataset.providerIndex = String(providerIndex);
        editor.dataset.routeIndex = String(routeIndex);
        const grid = document.createElement('div');
        grid.className = 'route-editor-grid';
        const persisted = providerPoolPersistedRouteKeys.has(
          providerPoolRouteKey(provider.id, route.id),
        );
        grid.append(
          createProviderPoolField(
            '路由 ID',
            createProviderPoolInput('data-route-field', 'id', route.id, { readOnly: persisted }),
          ),
          createProviderPoolField(
            '请求模型',
            createProviderPoolInput(
              'data-route-field',
              'requested_model',
              route.requested_model,
            ),
          ),
          createProviderPoolField(
            '上游模型',
            createProviderPoolInput('data-route-field', 'routed_model', route.routed_model),
          ),
        );
        const actions = document.createElement('div');
        actions.className = 'provider-pool-inline-actions';
        actions.appendChild(createProviderPoolActionButton('删除路由', 'remove-route'));
        grid.appendChild(actions);
        editor.appendChild(grid);
        return editor;
      }

      function createProviderPoolProviderEditor(provider, providerIndex) {
        const editor = document.createElement('section');
        editor.className = 'provider-editor';
        editor.setAttribute('data-provider-editor', '');
        editor.setAttribute('data-provider-id', String(provider.id || ''));
        editor.dataset.providerIndex = String(providerIndex);
        const heading = document.createElement('div');
        heading.className = 'provider-editor-heading';
        const title = document.createElement('h3');
        title.textContent = provider.name || provider.id || '未命名供应商';
        heading.append(
          title,
          createProviderPoolActionButton('删除供应商', 'remove-provider'),
        );

        const body = document.createElement('div');
        body.className = 'provider-editor-body';
        const grid = document.createElement('div');
        grid.className = 'provider-editor-grid';
        const persisted = providerPoolPersistedProviderIds.has(String(provider.id || ''));
        grid.append(
          createProviderPoolField(
            '供应商 ID',
            createProviderPoolInput('data-provider-field', 'id', provider.id, { readOnly: persisted }),
          ),
          createProviderPoolField(
            '供应商名称',
            createProviderPoolInput('data-provider-field', 'name', provider.name),
          ),
          createProviderPoolToggle('data-provider-field', 'enabled', '启用供应商', provider.enabled !== false),
          createProviderPoolField(
            'Base URL',
            createProviderPoolInput('data-provider-field', 'base_url', provider.base_url),
            { spanAll: true },
          ),
          createProviderPoolField(
            '优先级',
            createProviderPoolInput('data-provider-field', 'priority', provider.priority, {
              type: 'number', min: 0, max: 100000, step: 1,
            }),
          ),
          createProviderPoolField(
            '权重',
            createProviderPoolInput('data-provider-field', 'weight', provider.weight, {
              type: 'number', min: 1, max: 10000, step: 1,
            }),
          ),
          createProviderPoolField(
            '供应商并发',
            createProviderPoolInput('data-provider-field', 'max_concurrency', provider.max_concurrency, {
              type: 'number', min: 1, max: 256, step: 1,
            }),
          ),
          createProviderPoolField(
            'State Namespace',
            createProviderPoolInput('data-provider-field', 'state_namespace', provider.state_namespace),
          ),
          createProviderPoolField(
            '冷却覆盖',
            createProviderPoolSelect(
              'data-provider-field',
              'cooldown_mode',
              provider.cooldown_mode,
              [
                { value: 'inherit', label: 'inherit' },
                { value: 'disabled', label: 'disabled' },
              ],
            ),
          ),
          createProviderPoolField(
            '熔断覆盖',
            createProviderPoolSelect(
              'data-provider-field',
              'circuit_breaker_mode',
              provider.circuit_breaker_mode,
              [
                { value: 'inherit', label: 'inherit' },
                { value: 'disabled', label: 'disabled' },
              ],
            ),
          ),
          createProviderPoolField(
            '未映射模型',
            createProviderPoolSelect(
              'data-provider-field',
              'unmapped_policy',
              provider.model_routing?.unmapped_policy,
              [
                { value: 'passthrough', label: 'passthrough' },
                { value: 'strict', label: 'strict' },
              ],
            ),
          ),
          createProviderPoolField(
            'Previous ID 不存在错误码',
            createProviderPoolInput(
              'data-provider-field',
              'responses_state_not_found_codes',
              Array.isArray(provider.responses_state_not_found_codes)
                ? provider.responses_state_not_found_codes.join(', ')
                : '',
            ),
            { spanAll: true },
          ),
        );
        body.appendChild(grid);

        const accountSection = document.createElement('div');
        accountSection.className = 'provider-subsection';
        const accountHeading = document.createElement('div');
        accountHeading.className = 'provider-subsection-heading';
        const accountTitle = document.createElement('h4');
        accountTitle.textContent = '账号池';
        accountHeading.append(
          accountTitle,
          createProviderPoolActionButton('添加账号', 'add-account', 'primary'),
        );
        const accountList = document.createElement('div');
        accountList.className = 'provider-account-list';
        for (const [accountIndex, account] of (provider.accounts || []).entries()) {
          accountList.appendChild(
            createProviderPoolAccountEditor(provider, account, providerIndex, accountIndex),
          );
        }
        if (!accountList.childElementCount) {
          const empty = document.createElement('p');
          empty.className = 'provider-pool-empty';
          empty.textContent = '暂无账号';
          accountList.appendChild(empty);
        }
        accountSection.append(accountHeading, accountList);

        const routeSection = document.createElement('div');
        routeSection.className = 'provider-subsection';
        const routeHeading = document.createElement('div');
        routeHeading.className = 'provider-subsection-heading';
        const routeTitle = document.createElement('h4');
        routeTitle.textContent = '模型路由';
        routeHeading.append(
          routeTitle,
          createProviderPoolActionButton('添加路由', 'add-route', 'primary'),
        );
        const routeList = document.createElement('div');
        routeList.className = 'provider-route-list';
        for (const [routeIndex, route] of (provider.model_routing?.routes || []).entries()) {
          routeList.appendChild(
            createProviderPoolRouteEditor(provider, route, providerIndex, routeIndex),
          );
        }
        if (!routeList.childElementCount) {
          const empty = document.createElement('p');
          empty.className = 'provider-pool-empty';
          empty.textContent = '暂无模型路由';
          routeList.appendChild(empty);
        }
        routeSection.append(routeHeading, routeList);
        body.append(accountSection, routeSection);
        editor.append(heading, body);
        return editor;
      }

      function renderProviderPoolEditors() {
        refs.providerPoolProviders.replaceChildren();
        const providers = Array.isArray(providerPoolDraft?.providers)
          ? providerPoolDraft.providers
          : [];
        providers.forEach((provider, providerIndex) => {
          refs.providerPoolProviders.appendChild(
            createProviderPoolProviderEditor(provider, providerIndex),
          );
        });
        if (!providers.length) {
          const empty = document.createElement('p');
          empty.className = 'provider-pool-empty';
          empty.textContent = '暂无供应商';
          refs.providerPoolProviders.appendChild(empty);
        }
      }

      function fillProviderPoolRootControls() {
        const pool = providerPoolDraft || {};
        refs.providerPoolEnabledInput.checked = pool.enabled === true;
        refs.providerPoolSelectionModeSelect.value =
          pool.selection?.mode === 'weighted_share' ? 'weighted_share' : 'priority_overflow';
        refs.providerPoolFetchEnabledInput.checked =
          pool.upstream_fetch_concurrency?.enabled !== false;
        refs.providerPoolFetchLimitInput.value = String(
          pool.upstream_fetch_concurrency?.limit ?? 15,
        );
        refs.providerPoolMaxQueuedRequestsInput.value = String(pool.max_queued_requests ?? 100);
        refs.providerPoolMaxSwitchesRoundInput.value = String(
          pool.selection?.max_provider_switches_per_round ?? 2,
        );
        refs.providerPoolMaxSwitchesRequestInput.value = String(
          pool.selection?.max_provider_switches_per_request ?? 8,
        );
        refs.providerPoolModelRoutingEnabledInput.checked = pool.model_routing?.enabled === true;
        refs.providerPoolCooldownEnabledInput.checked = pool.cooldown?.enabled !== false;
        refs.providerPoolCircuitBreakerEnabledInput.checked =
          pool.circuit_breaker?.enabled !== false;
        refs.providerPoolAffinityEnabledInput.checked =
          pool.stateful_affinity?.enabled !== false;
        refs.providerPoolAffinityMaxEntriesInput.value = String(
          pool.stateful_affinity?.max_entries ?? 50000,
        );
      }

      function loadProviderPoolDraft(config) {
        providerPoolDraft = cloneProviderPoolUiValue(config?.provider_pool || {
          enabled: false,
          providers: [],
        });
        providerPoolRevision = Number.isSafeInteger(config?.config_revision)
          ? config.config_revision
          : null;
        providerPoolDirty = false;
        providerPoolCredentialStates = new WeakMap();
        providerPoolPersistedProviderIds = new Set();
        providerPoolPersistedAccountKeys = new Set();
        providerPoolPersistedRouteKeys = new Set();
        for (const provider of providerPoolDraft.providers || []) {
          providerPoolPersistedProviderIds.add(String(provider.id || ''));
          for (const account of provider.accounts || []) {
            providerPoolPersistedAccountKeys.add(
              providerPoolAccountKey(provider.id, account.id),
            );
            providerPoolCredentialStates.set(account, { op: 'keep', value: '' });
          }
          for (const route of provider.model_routing?.routes || []) {
            providerPoolPersistedRouteKeys.add(providerPoolRouteKey(provider.id, route.id));
          }
        }
        refs.providerPoolRevisionValue.textContent =
          '配置版本 ' + String(providerPoolRevision ?? '-');
        setProviderPoolMessage('', '');
        fillProviderPoolRootControls();
        renderProviderPoolEditors();
      }

      function syncProviderPoolRootDraft() {
        if (!providerPoolDraft) return;
        providerPoolDraft.enabled = refs.providerPoolEnabledInput.checked;
        providerPoolDraft.max_queued_requests = providerPoolNumericValue(
          refs.providerPoolMaxQueuedRequestsInput.value,
        );
        providerPoolDraft.upstream_fetch_concurrency ||= {};
        providerPoolDraft.upstream_fetch_concurrency.enabled =
          refs.providerPoolFetchEnabledInput.checked;
        providerPoolDraft.upstream_fetch_concurrency.limit = providerPoolNumericValue(
          refs.providerPoolFetchLimitInput.value,
        );
        providerPoolDraft.selection ||= {};
        providerPoolDraft.selection.mode = refs.providerPoolSelectionModeSelect.value;
        providerPoolDraft.selection.max_provider_switches_per_round = providerPoolNumericValue(
          refs.providerPoolMaxSwitchesRoundInput.value,
        );
        providerPoolDraft.selection.max_provider_switches_per_request = providerPoolNumericValue(
          refs.providerPoolMaxSwitchesRequestInput.value,
        );
        providerPoolDraft.model_routing ||= {};
        providerPoolDraft.model_routing.enabled = refs.providerPoolModelRoutingEnabledInput.checked;
        providerPoolDraft.cooldown ||= {};
        providerPoolDraft.cooldown.enabled = refs.providerPoolCooldownEnabledInput.checked;
        providerPoolDraft.circuit_breaker ||= {};
        providerPoolDraft.circuit_breaker.enabled =
          refs.providerPoolCircuitBreakerEnabledInput.checked;
        providerPoolDraft.stateful_affinity ||= {};
        providerPoolDraft.stateful_affinity.enabled = refs.providerPoolAffinityEnabledInput.checked;
        providerPoolDraft.stateful_affinity.max_entries = providerPoolNumericValue(
          refs.providerPoolAffinityMaxEntriesInput.value,
        );
        markProviderPoolDirty();
      }

      function providerPoolEditorContext(target) {
        const providerEditor = target.closest?.('[data-provider-editor]');
        const providerIndex = Number(providerEditor?.dataset?.providerIndex);
        const provider = Number.isSafeInteger(providerIndex)
          ? providerPoolDraft?.providers?.[providerIndex]
          : null;
        const accountEditor = target.closest?.('[data-account-editor]');
        const accountIndex = Number(accountEditor?.dataset?.accountIndex);
        const account = provider && Number.isSafeInteger(accountIndex)
          ? provider.accounts?.[accountIndex]
          : null;
        const routeEditor = target.closest?.('[data-route-editor]');
        const routeIndex = Number(routeEditor?.dataset?.routeIndex);
        const route = provider && Number.isSafeInteger(routeIndex)
          ? provider.model_routing?.routes?.[routeIndex]
          : null;
        return { providerEditor, providerIndex, provider, accountIndex, account, routeIndex, route };
      }

      function handleProviderPoolEditorInput(event) {
        const target = event.target;
        if (!target || !providerPoolDraft) return;
        const context = providerPoolEditorContext(target);
        const providerField = target.getAttribute?.('data-provider-field');
        const accountField = target.getAttribute?.('data-account-field');
        const routeField = target.getAttribute?.('data-route-field');
        if (providerField && context.provider) {
          if (providerField === 'enabled') {
            context.provider.enabled = target.checked;
          } else if (['priority', 'weight', 'max_concurrency'].includes(providerField)) {
            context.provider[providerField] = providerPoolNumericValue(target.value);
          } else if (providerField === 'unmapped_policy') {
            context.provider.model_routing ||= { routes: [] };
            context.provider.model_routing.unmapped_policy = target.value;
          } else if (providerField === 'responses_state_not_found_codes') {
            context.provider.responses_state_not_found_codes = String(target.value || '')
              .split(',')
              .map((value) => value.trim())
              .filter(Boolean);
          } else {
            context.provider[providerField] = target.value;
          }
          markProviderPoolDirty();
          return;
        }
        if (accountField && context.account) {
          if (accountField === 'credential_op') {
            const state = providerPoolCredentialStates.get(context.account) || { value: '' };
            state.op = target.value;
            if (state.op !== 'replace') state.value = '';
            providerPoolCredentialStates.set(context.account, state);
            const valueInput = context.account
              ? target.closest('[data-account-editor]')?.querySelector('[data-account-field="credential_value"]')
              : null;
            if (valueInput) {
              valueInput.disabled = state.op !== 'replace';
              if (state.op !== 'replace') valueInput.value = '';
            }
          } else if (accountField === 'credential_value') {
            const state = providerPoolCredentialStates.get(context.account) || { op: 'replace' };
            state.value = target.value;
            providerPoolCredentialStates.set(context.account, state);
          } else if (accountField === 'enabled') {
            context.account.enabled = target.checked;
          } else if (accountField === 'max_concurrency') {
            context.account.max_concurrency = providerPoolNumericValue(target.value);
          } else {
            context.account[accountField] = target.value;
          }
          markProviderPoolDirty();
          return;
        }
        if (routeField && context.route) {
          context.route[routeField] = target.value;
          markProviderPoolDirty();
        }
      }

      function nextProviderPoolId(prefix) {
        const id = prefix + '-new-' + String(providerPoolNewIdSequence++);
        return id.toLowerCase();
      }

      function addProviderPoolProvider() {
        if (!providerPoolDraft) return;
        const providerId = nextProviderPoolId('provider');
        const accountId = nextProviderPoolId('account');
        const account = {
          id: accountId,
          name: 'New Account',
          enabled: true,
          max_concurrency: 1,
          state_scope_id: accountId,
          credential_configured: false,
          credential_preview: null,
        };
        const provider = {
          id: providerId,
          name: 'New Provider',
          enabled: true,
          base_url: '',
          priority: 10,
          weight: 1,
          max_concurrency: 1,
          state_namespace: providerId,
          cooldown_mode: 'inherit',
          circuit_breaker_mode: 'inherit',
          responses_state_not_found_codes: [],
          model_routing: { unmapped_policy: 'passthrough', routes: [] },
          accounts: [account],
        };
        providerPoolDraft.providers ||= [];
        providerPoolDraft.providers.push(provider);
        providerPoolCredentialStates.set(account, { op: 'replace', value: '' });
        markProviderPoolDirty();
        renderProviderPoolEditors();
      }

      function handleProviderPoolEditorAction(event) {
        const trigger = event.target?.closest?.('[data-action]');
        if (!trigger || !refs.providerPoolProviders.contains(trigger) || !providerPoolDraft) return;
        const action = trigger.getAttribute('data-action');
        const context = providerPoolEditorContext(trigger);
        if (!context.provider || !Number.isSafeInteger(context.providerIndex)) return;
        if (action === 'remove-provider') {
          providerPoolDraft.providers.splice(context.providerIndex, 1);
        } else if (action === 'add-account') {
          const accountId = nextProviderPoolId('account');
          const account = {
            id: accountId,
            name: 'New Account',
            enabled: true,
            max_concurrency: 1,
            state_scope_id: accountId,
            credential_configured: false,
            credential_preview: null,
          };
          context.provider.accounts ||= [];
          context.provider.accounts.push(account);
          providerPoolCredentialStates.set(account, { op: 'replace', value: '' });
        } else if (action === 'remove-account' && Number.isSafeInteger(context.accountIndex)) {
          context.provider.accounts.splice(context.accountIndex, 1);
        } else if (action === 'add-route') {
          context.provider.model_routing ||= { unmapped_policy: 'passthrough', routes: [] };
          context.provider.model_routing.routes ||= [];
          context.provider.model_routing.routes.push({
            id: nextProviderPoolId('route'),
            requested_model: '',
            routed_model: '',
          });
        } else if (action === 'remove-route' && Number.isSafeInteger(context.routeIndex)) {
          context.provider.model_routing.routes.splice(context.routeIndex, 1);
        } else {
          return;
        }
        markProviderPoolDirty();
        renderProviderPoolEditors();
      }

      function buildProviderPoolCredentialOperations() {
        const operations = [];
        for (const provider of providerPoolDraft?.providers || []) {
          for (const account of provider.accounts || []) {
            const persisted = providerPoolPersistedAccountKeys.has(
              providerPoolAccountKey(provider.id, account.id),
            );
            const state = providerPoolCredentialStates.get(account) || {
              op: persisted ? 'keep' : 'replace',
              value: '',
            };
            const operation = {
              provider_id: provider.id,
              account_id: account.id,
              op: state.op,
            };
            if (state.op === 'replace') {
              if (!String(state.value || '').trim()) {
                throw new Error('账号 ' + String(account.id || '-') + ' 的替换密钥不能为空');
              }
              operation.value = state.value;
            }
            operations.push(operation);
          }
        }
        return operations;
      }

      async function saveProviderPool() {
        if (!providerPoolDraft || !Number.isSafeInteger(providerPoolRevision)) {
          setProviderPoolMessage('尚未取得可保存的服务端配置版本。', 'error');
          return;
        }
        refs.providerPoolSaveButton.disabled = true;
        refs.providerPoolRefreshButton.disabled = true;
        setProviderPoolMessage('正在保存供应商池...', '');
        try {
          syncProviderPoolRootDraft();
          const response = await fetch(ui.configPath, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              expected_revision: providerPoolRevision,
              provider_pool: cloneProviderPoolUiValue(providerPoolDraft),
              credential_ops: buildProviderPoolCredentialOperations(),
            }),
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '保存供应商池失败');
          }
          fillStatus(payload, { preferFormEnabled: false });
          fillForm(payload.config || {}, { forceProviderPool: true });
          hasLoadedForm = true;
          await loadLogs(false);
          setProviderPoolMessage('供应商池已保存并热更新。', 'success');
        } catch (error) {
          setProviderPoolMessage(error?.message || String(error), 'error');
        } finally {
          refs.providerPoolSaveButton.disabled = false;
          refs.providerPoolRefreshButton.disabled = false;
        }
      }

      function createProviderPoolRuntimeItem(titleText, detailText) {
        const item = document.createElement('div');
        item.className = 'provider-pool-runtime-item';
        const title = document.createElement('strong');
        title.textContent = titleText;
        const detail = document.createElement('span');
        detail.textContent = detailText;
        item.append(title, detail);
        return item;
      }

      function renderProviderPoolRuntime(runtime, affinity) {
        refs.providerPoolRuntimeSummary.replaceChildren();
        refs.providerPoolRuntimeSummary.append(
          createProviderPoolRuntimeItem(
            '全局 Fetch',
            String(runtime?.global?.inflight ?? 0) + ' / ' +
              (runtime?.global?.enabled ? String(runtime?.global?.limit ?? '-') : '不限'),
          ),
          createProviderPoolRuntimeItem(
            '等待调度',
            String(runtime?.dispatchWaiting ?? 0),
          ),
          createProviderPoolRuntimeItem(
            'Affinity',
            String(affinity?.size ?? 0) + ' / ' + String(affinity?.maxEntries ?? '-'),
          ),
        );
        for (const provider of runtime?.providers || []) {
          refs.providerPoolRuntimeSummary.appendChild(
            createProviderPoolRuntimeItem(
              '供应商 ' + String(provider.providerId || '-'),
              String(provider.inflight ?? 0) + ' / ' + String(provider.maxConcurrency ?? '-') +
                ' · ' + (provider.available ? '可调度' : String(provider.availabilityReason || '不可调度')),
            ),
          );
          for (const account of provider.accounts || []) {
            refs.providerPoolRuntimeSummary.appendChild(
              createProviderPoolRuntimeItem(
                '账号 ' + String(provider.providerId || '-') + '/' + String(account.accountId || '-'),
                String(account.inflight ?? 0) + ' / ' + String(account.maxConcurrency ?? '-') +
                  ' · ' + (account.available ? '可调度' : String(account.availabilityReason || '不可调度')),
              ),
            );
          }
        }
        for (const draining of runtime?.draining || []) {
          refs.providerPoolRuntimeSummary.appendChild(
            createProviderPoolRuntimeItem(
              'DRAINING ' + String(draining.kind || '-'),
              String(draining.providerId || '-') + '/' + String(draining.accountId || '-') +
                ' · inflight ' + String(draining.inflight ?? 0),
            ),
          );
        }
      }

      function renderProviderPoolHealth(health) {
        refs.providerPoolHealthList.replaceChildren();
        const entries = [
          ...(health?.cooldowns || []).map((entry) => ({ feature: 'cooldown', entry })),
          ...(health?.breakers || []).map((entry) => ({ feature: 'circuit_breaker', entry })),
        ];
        for (const { feature, entry } of entries) {
          const row = document.createElement('div');
          row.className = 'provider-pool-health-entry';
          row.setAttribute('data-health-entry', '');
          row.setAttribute('data-health-feature', feature);
          row.setAttribute('data-provider-id', String(entry?.scope?.provider_id || ''));
          row.setAttribute('data-account-id', String(entry?.scope?.account_id || ''));
          row.setAttribute('data-route-id', String(entry?.scope?.route_id || ''));
          row.setAttribute('data-scope-kind', String(entry?.scope?.kind || 'provider'));
          const summary = document.createElement('div');
          const title = document.createElement('strong');
          title.textContent =
            (feature === 'cooldown' ? '冷却' : '熔断') + ' · ' +
            String(entry?.scope?.provider_id || '-') +
            (entry?.scope?.account_id ? '/' + String(entry.scope.account_id) : '') +
            (entry?.scope?.route_id ? '/' + String(entry.scope.route_id) : '');
          const detail = document.createElement('span');
          detail.textContent =
            String(entry?.state || '-') + ' · 剩余 ' + String(entry?.remaining_ms ?? 0) +
            ' ms · 恢复系数 ' + String(entry?.recovery_factor_bps ?? 10000) +
            ' · Half-open ' + (entry?.half_open_occupied ? '占用' : '空闲');
          summary.append(title, detail);
          const release = document.createElement('button');
          release.type = 'button';
          release.className = 'secondary';
          release.setAttribute('data-health-release', '');
          release.textContent = '立即解除';
          row.append(summary, release);
          refs.providerPoolHealthList.appendChild(row);
        }
        if (!entries.length) {
          const empty = document.createElement('p');
          empty.className = 'provider-pool-empty';
          empty.textContent = '当前没有活动冷却或熔断';
          refs.providerPoolHealthList.appendChild(empty);
        }
      }

      async function releaseProviderPoolHealth(trigger) {
        const row = trigger.closest('[data-health-entry]');
        if (!row) return;
        trigger.disabled = true;
        setProviderPoolMessage('正在解除健康限制...', '');
        try {
          const response = await fetch(ui.providerPoolHealthReleasePath, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              feature: row.getAttribute('data-health-feature'),
              scope: {
                kind: row.getAttribute('data-scope-kind'),
                provider_id: row.getAttribute('data-provider-id') || null,
                account_id: row.getAttribute('data-account-id') || null,
                route_id: row.getAttribute('data-route-id') || null,
              },
            }),
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '解除健康限制失败');
          }
          renderProviderPoolHealth(payload.provider_pool_health || {});
          setProviderPoolMessage('已进入精确 scope 的 half-open。', 'success');
        } catch (error) {
          setProviderPoolMessage(error?.message || String(error), 'error');
        } finally {
          trigger.disabled = false;
        }
      }

      // 管理页轮询不能无限等待单个请求，否则一个失联 API 会阻塞后续刷新。
      async function fetchWithTimeout(resource, options = {}, timeoutMs = 8000) {
        const controller = new AbortController();
        const timer = window.setTimeout(() => controller.abort(), timeoutMs);
        try {
          return await fetch(resource, { ...options, signal: controller.signal });
        } finally {
          window.clearTimeout(timer);
        }
      }

      function formatTimestamp(value) {
        if (!value) {
          return '-';
        }
        const date = new Date(value);
        if (Number.isNaN(date.getTime())) {
          return value;
        }
        return date.toLocaleString('zh-CN', { hour12: false });
      }

      function formatPercent(value) {
        return Number.isFinite(value) ? (value * 100).toFixed(2) + '%' : '0.00%';
      }

      function formatNumber(value, digits) {
        const number = Number(value);
        if (!Number.isFinite(number)) {
          return '0';
        }
        if (Number.isInteger(digits)) {
          return number.toFixed(digits);
        }
        return String(number);
      }

      function formatMs(value) {
        const number = Number(value);
        return Number.isFinite(number) ? number.toFixed(0) + ' ms' : '-';
      }

      function formatReasoningTokens(entries) {
        const tokens = (Array.isArray(entries) ? entries : [])
          .filter((entry) => Number(entry?.count || 0) > 1);
        if (tokens.length === 0) {
          return '无重复 token';
        }
        return tokens
          .map((entry) => String(entry?.value ?? '-') + ' x' + String(entry?.count ?? 0))
          .join('，');
      }

      function formatPathCounts(pathCounts) {
        const entries = Object.entries(pathCounts || {})
          .filter((entry) => Number(entry[1]) > 0)
          .sort((left, right) => Number(right[1]) - Number(left[1]));
        if (entries.length === 0) {
          return '无';
        }
        const visibleEntries = entries.slice(0, 3);
        const hiddenCount = entries.length - visibleEntries.length;
        const visibleText = visibleEntries
          .map((entry) => entry[0] + ' x' + String(entry[1]))
          .join('，');
        if (hiddenCount <= 0) {
          return visibleText;
        }
        return visibleText + '，其余 ' + String(hiddenCount) + ' 项';
      }

      function escapeHtml(value) {
        return String(value ?? '')
          .replaceAll('&', '&amp;')
          .replaceAll('<', '&lt;')
          .replaceAll('>', '&gt;')
          .replaceAll('"', '&quot;')
          .replaceAll("'", '&#39;');
      }

      function toLocalDateInputValue(date) {
        const year = date.getFullYear();
        const month = String(date.getMonth() + 1).padStart(2, '0');
        const day = String(date.getDate()).padStart(2, '0');
        return year + '-' + month + '-' + day;
      }

      function setReasoningBehaviorDateRange(dateFrom, dateTo) {
        reasoningBehaviorDateFrom = dateFrom || null;
        reasoningBehaviorDateTo = dateTo || null;
        if (refs.reasoningDateFromInput) {
          refs.reasoningDateFromInput.value = reasoningBehaviorDateFrom || '';
        }
        if (refs.reasoningDateToInput) {
          refs.reasoningDateToInput.value = reasoningBehaviorDateTo || '';
        }
        if (refs.reasoningRangeChip) {
          refs.reasoningRangeChip.textContent = formatReasoningBehaviorDateRangeLabel(
            reasoningBehaviorDateFrom,
            reasoningBehaviorDateTo,
          );
        }
      }

      function getReasoningBehaviorRequestUrl(baseUrl) {
        const url = new URL(baseUrl || ui.reasoningBehaviorPath, window.location.origin);
        if (reasoningBehaviorDateFrom) {
          url.searchParams.set('date_from', reasoningBehaviorDateFrom);
        }
        if (reasoningBehaviorDateTo) {
          url.searchParams.set('date_to', reasoningBehaviorDateTo);
        }
        return url;
      }

      function formatReasoningBehaviorDateRangeLabel(dateFrom, dateTo) {
        if (dateFrom && dateTo) {
          return '当前时间窗：' + dateFrom + ' 至 ' + dateTo;
        }
        if (dateFrom) {
          return '当前时间窗：' + dateFrom + ' 起';
        }
        if (dateTo) {
          return '当前时间窗：截至 ' + dateTo;
        }
        return '当前时间窗：默认最近窗口';
      }

      function buildReasoningBehaviorExportUrl(format) {
        const url = getReasoningBehaviorRequestUrl(ui.reasoningBehaviorExportPath);
        url.searchParams.set('format', format);
        return url.toString();
      }

      function countReasoningDateRangeDays(dateFrom, dateTo) {
        if (!dateFrom || !dateTo) {
          return null;
        }
        const fromMs = Date.parse(dateFrom + 'T00:00:00.000Z');
        const toMs = Date.parse(dateTo + 'T00:00:00.000Z');
        if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs < fromMs) {
          return null;
        }
        return Math.floor((toMs - fromMs) / 86400000) + 1;
      }

      function shouldUseBackgroundReasoningExport() {
        const rangeDays = countReasoningDateRangeDays(
          reasoningBehaviorDateFrom,
          reasoningBehaviorDateTo,
        );
        return (
          rangeDays !== null &&
          rangeDays >= Number(ui.reasoningBackgroundExportMinDays || 32)
        );
      }

      function setReasoningExportProgress(job, message) {
        if (!refs.reasoningExportProgress) {
          return;
        }
        refs.reasoningExportProgress.hidden = false;
        const percent = Math.max(0, Math.min(1, Number(job?.progress?.percent || 0)));
        if (refs.reasoningExportProgressFill) {
          refs.reasoningExportProgressFill.style.width = String(Math.round(percent * 100)) + '%';
        }
        if (refs.reasoningExportProgressText) {
          const processed = Number(job?.progress?.processed_days || 0);
          const total = Number(job?.progress?.total_days || 0);
          const status = job?.status || 'queued';
          refs.reasoningExportProgressText.textContent =
            message ||
            '后台导出 ' + status + '：已处理 ' + String(processed) + ' / ' + String(total) + ' 天，可以继续正常使用 gateway。';
        }
        if (refs.reasoningExportDownloadLink) {
          const downloadUrl = job?.download_url || '';
          refs.reasoningExportDownloadLink.hidden = !downloadUrl;
          refs.reasoningExportDownloadLink.href = downloadUrl || '#';
        }
      }

      async function pollReasoningExportJob(jobId) {
        if (!jobId) {
          return;
        }
        const url = ui.reasoningBehaviorExportPath + '/jobs/' + encodeURIComponent(jobId);
        const response = await fetch(url, { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '后台导出任务状态查询失败');
        }
        const job = payload?.export_job;
        setReasoningExportProgress(job);
        if (job?.status === 'completed') {
          setReasoningExportProgress(job, '后台导出完成，可以下载文件。');
          return;
        }
        if (job?.status === 'failed') {
          setReasoningExportProgress(job, '后台导出失败：' + String(job?.error_message || '未知错误'));
          return;
        }
        reasoningExportPollTimer = window.setTimeout(() => {
          pollReasoningExportJob(jobId).catch((error) => setMessage(error?.message || String(error), 'error'));
        }, 800);
      }

      async function openReasoningBehaviorExport(format) {
        const url = buildReasoningBehaviorExportUrl(format);
        if (reasoningExportPollTimer) {
          window.clearTimeout(reasoningExportPollTimer);
          reasoningExportPollTimer = null;
        }
        if (!shouldUseBackgroundReasoningExport()) {
          if (refs.reasoningExportProgress) {
            refs.reasoningExportProgress.hidden = true;
          }
          if (typeof window.open === 'function') {
            window.open(url, '_blank');
          } else {
            window.location.href = url;
          }
          return;
        }
        setReasoningExportProgress(
          { status: 'queued', progress: { processed_days: 0, total_days: 0, percent: 0 } },
          '正在创建后台导出任务，可以继续正常使用 gateway。',
        );
        const response = await fetch(url, { cache: 'no-store' });
        const contentType = response.headers?.get?.('content-type') || '';
        if (response.status === 202 || contentType.includes('application/json')) {
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '导出失败');
          }
          if (payload?.export_job?.job_id) {
            setReasoningExportProgress(payload.export_job, payload.message);
            await pollReasoningExportJob(payload.export_job.job_id);
            return;
          }
        }
      }

      function buildSampleKey(sample) {
        return JSON.stringify({
          ts: sample?.ts || '',
          path: sample?.path || '',
          local: sample?.effective_local_model || '',
          first: sample?.first_observed_model || '',
          last: sample?.last_observed_model || '',
          anomaly: sample?.anomaly_type || '',
          confidence: sample?.confidence || '',
        });
      }

      function parseReasoningInput() {
        return refs.reasoningInput.value
          .split(/[\\s,]+/)
          .map((value) => value.trim())
          .filter(Boolean)
          .map((value) => Number.parseInt(value, 10))
          .filter((value) => Number.isInteger(value));
      }

      function parseEndpointsInput() {
        return refs.endpointsInput.value
          .split(/\\r?\\n/)
          .map((value) => value.trim())
          .filter(Boolean);
      }

      function describeInterceptMode(interceptStreaming, interceptNonStreaming) {
        if (interceptStreaming && interceptNonStreaming) {
          return '流式+非流式';
        }
        if (interceptStreaming) {
          return '仅流式';
        }
        if (interceptNonStreaming) {
          return '仅非流式';
        }
        return '未选择';
      }

      function syncInterceptModeValueFromForm() {
        refs.interceptModeValue.textContent = describeInterceptMode(
          refs.interceptStreamingInput.checked,
          refs.interceptNonStreamingInput.checked,
        );
      }

      function describeRuleTargetFromForm() {
        if (refs.interceptRuleModeSelect.value === 'none') {
          return 'reasoning 直接透传';
        }
        if (refs.interceptRuleModeSelect.value === 'final_answer_only_high_xhigh') {
          return 'final answer only（high/xhigh，排除普通 0）';
        }
        if (refs.reasoningMatchModeSelect.value === 'formula_518n_minus_2') {
          return 'reasoning_tokens 命中 518*n - 2 规则';
        }
        try {
          const values = parseReasoningInput();
          return 'reasoning_tokens 命中 ' + values.join(' / ');
        } catch {
          return 'reasoning_tokens 命中当前输入值';
        }
      }

      function syncReasoningMatchModeFromForm() {
        const ruleDisabled = refs.interceptRuleModeSelect.value === 'none';
        const formulaMode = refs.reasoningMatchModeSelect.value === 'formula_518n_minus_2';
        refs.reasoningMatchModeSelect.disabled = ruleDisabled;
        refs.reasoningInput.disabled = ruleDisabled || formulaMode;
        refs.reasoningEqualsField.classList.toggle('is-formula-locked', ruleDisabled || formulaMode);
        refs.reasoningEqualsHint.textContent = ruleDisabled
          ? '当前不使用 reasoning 规则；这些值会保留，切回规则模式后继续使用。'
          : formulaMode
          ? '公式模式已接管命中条件：这里仅保留为回退/参考列表，不能直接编辑。'
          : '手动模式下多个值用英文逗号或空格分隔；选择 518*n - 2 规则时，这里只保留为回退/参考列表。';
      }

      function syncInterceptRuleModeFromForm() {
        const ruleDisabled = refs.interceptRuleModeSelect.value === 'none';
        [
          refs.streamActionStrict502Input,
          refs.streamActionDisconnectInput,
          refs.streamActionContinuationRecoveryInput,
          refs.interceptStreamingInput,
          refs.interceptNonStreamingInput,
        ].forEach((control) => {
          control.disabled = ruleDisabled;
        });
        syncReasoningMatchModeFromForm();
        syncPolicySummaryFromForm();
      }

      function syncLatencyGuardControlsFromForm() {
        const disabled = !refs.latencyGuardEnabledInput.checked;
        refs.firstProgressTimeoutMsInput.disabled = disabled;
        refs.firstProgressActionSelect.disabled = disabled;
        refs.totalTimeoutMsInput.disabled = disabled;
      }

      function syncConcurrencyLimitControlsFromForm() {
        const enabled = refs.maxConcurrentRequestsEnabledInput.checked;
        const limit = Number.parseInt(refs.maxConcurrentRequestsInput.value, 10);
        const limitText = Number.isSafeInteger(limit) && limit >= 1 && limit <= 64
          ? String(limit)
          : '未填写';
        refs.maxConcurrentRequestsHint.textContent = enabled
          ? '当前生效：最多同时执行 ' + limitText + ' 个外层请求，超出的请求按 FIFO 排队。'
          : '当前关闭：请求不限并发；该数值会保留，重新开启后继续作为上限。';
      }

      function getErrorRetryControlRows() {
        return [
          ['Capacity', refs.capacityRetryEnabledInput, refs.capacityRetryMaxRetriesInput, refs.capacityRetryIntervalMsInput],
          ['HTTP 429', refs.http429RetryEnabledInput, refs.http429RetryMaxRetriesInput, refs.http429RetryIntervalMsInput],
          ['HTTP 502/503 上游不可用', refs.upstreamUnavailableRetryEnabledInput, refs.upstreamUnavailableRetryMaxRetriesInput, refs.upstreamUnavailableRetryIntervalMsInput],
          ['其它 4xx', refs.http4xxRetryEnabledInput, refs.http4xxRetryMaxRetriesInput, refs.http4xxRetryIntervalMsInput],
          ['其它 5xx', refs.http5xxRetryEnabledInput, refs.http5xxRetryMaxRetriesInput, refs.http5xxRetryIntervalMsInput],
          ['error.message 兜底', refs.errorMessageRetryEnabledInput, refs.errorMessageRetryMaxRetriesInput, refs.errorMessageRetryIntervalMsInput],
        ];
      }

      function syncErrorRetryControlsFromForm() {
        for (const [, enabledInput, maxRetriesInput, intervalInput] of getErrorRetryControlRows()) {
          maxRetriesInput.disabled = !enabledInput.checked;
          intervalInput.disabled = !enabledInput.checked;
        }
      }

      function describeStreamActionFromForm() {
        const attempts = Number.parseInt(refs.guardRetryAttemptsInput.value, 10);
        const safeAttempts = Number.isFinite(attempts) && attempts >= 0 ? attempts : 0;
        const statusCode = Number.parseInt(refs.statusCodeInput.value, 10) || 502;
        if (refs.streamActionContinuationRecoveryInput.checked) {
          return 'Responses 流式先续写恢复；最多追加尝试 ' + safeAttempts + ' 次，失败或仍命中返回 ' + statusCode;
        }
        if (refs.streamActionDisconnectInput.checked) {
          return '兼容旧行为：已透传时断开连接；未透传时最多追加尝试 ' + safeAttempts + ' 次，仍命中返回 ' + statusCode;
        }
        return '网关内重试；最多追加尝试 ' + safeAttempts + ' 次，仍命中返回 ' + statusCode;
      }

      function syncPolicySummaryFromForm() {
        const ruleSummary = refs.interceptRuleModeSelect.value === 'none'
          ? describeRuleTargetFromForm()
          : describeRuleTargetFromForm() + ' -> ' + describeStreamActionFromForm();
        const protectionSummary = getErrorRetryControlRows().map(
          ([label, enabledInput, maxRetriesInput, intervalInput]) =>
            label + ': ' + (enabledInput.checked ? '开启' : '关闭') +
              ' / ' + maxRetriesInput.value + ' 次 / ' + intervalInput.value + ' ms',
        );
        if (refs.latencyGuardEnabledInput.checked) {
          protectionSummary.push('响应超时保护已启用');
        }
        refs.policySummaryValue.textContent = ruleSummary + '；' + protectionSummary.join('；');
      }

      function getInterceptRuleModeFromForm() {
        return refs.interceptRuleModeSelect.value;
      }

      function getStreamActionFromForm() {
        if (refs.streamActionContinuationRecoveryInput.checked) {
          return 'continuation_recovery';
        }
        if (refs.streamActionDisconnectInput.checked) {
          return 'disconnect';
        }
        return 'strict_502';
      }

      function formatObservabilityUnitValue(value, unitBytes) {
        const numericValue = Number(value);
        if (!Number.isFinite(numericValue) || numericValue <= 0) {
          return '';
        }
        return String(numericValue / unitBytes);
      }

      function readObservabilityInteger(input, label) {
        const value = Number(input?.value);
        if (!Number.isSafeInteger(value) || value <= 0) {
          throw new Error(label + '必须是大于 0 的整数。');
        }
        return value;
      }

      function readObservabilityBytes(input, unitBytes, label) {
        const value = Number(input?.value);
        const bytes = Math.round(value * unitBytes);
        if (!Number.isFinite(value) || value <= 0 || !Number.isSafeInteger(bytes)) {
          throw new Error(label + '必须是大于 0 的有效数值。');
        }
        return bytes;
      }

      function readObservabilityMilliseconds(input, label) {
        return readObservabilityBytes(input, 1000, label);
      }

      function syncObservabilityModeFromForm() {
        const auditEnabled = refs.observabilityPersistenceModeSelect.value === 'audit';
        document.querySelectorAll('[data-observability-audit-control]').forEach((control) => {
          control.disabled = !auditEnabled;
        });
        refs.observabilityModeHint.textContent = auditEnabled
          ? '达到条数、大小或最长等待时间后，analytics 与拦截错误会批量写入硬盘。'
          : 'analytics 与拦截错误只保留在内存，重启后清空；gateway.log 仍按下面设置批量写入。';
      }

      function collectObservabilityPayloadFromForm() {
        const persistenceMode = refs.observabilityPersistenceModeSelect.value;
        if (persistenceMode !== 'lightweight' && persistenceMode !== 'audit') {
          throw new Error('观测存储方式无效。');
        }
        return {
          persistence_mode: persistenceMode,
          analytics: {
            flush_sample_threshold: readObservabilityInteger(
              refs.analyticsFlushSampleThresholdInput,
              'analytics 攒够样本数',
            ),
            flush_byte_threshold: readObservabilityBytes(
              refs.analyticsFlushMegabytesInput,
              1024 * 1024,
              'analytics 攒够大小',
            ),
            flush_max_delay_ms: readObservabilityMilliseconds(
              refs.analyticsFlushSecondsInput,
              'analytics 最长等待',
            ),
            memory_limit_bytes: readObservabilityBytes(
              refs.analyticsMemoryMegabytesInput,
              1024 * 1024,
              'analytics 内存上限',
            ),
          },
          intercept_errors: {
            flush_record_threshold: readObservabilityInteger(
              refs.interceptErrorsFlushRecordThresholdInput,
              '拦截错误攒够记录数',
            ),
            flush_byte_threshold: readObservabilityBytes(
              refs.interceptErrorsFlushMegabytesInput,
              1024 * 1024,
              '拦截错误攒够大小',
            ),
            flush_max_delay_ms: readObservabilityMilliseconds(
              refs.interceptErrorsFlushSecondsInput,
              '拦截错误最长等待',
            ),
            memory_limit_bytes: readObservabilityBytes(
              refs.interceptErrorsMemoryMegabytesInput,
              1024 * 1024,
              '拦截错误内存上限',
            ),
          },
          logs: {
            max_file_bytes: readObservabilityBytes(
              refs.logMaxFileMegabytesInput,
              1024 * 1024,
              '日志单文件上限',
            ),
            retention_max_bytes: readObservabilityBytes(
              refs.logRetentionMegabytesInput,
              1024 * 1024,
              '日志总保留上限',
            ),
            queue_max_bytes: readObservabilityBytes(
              refs.logQueueMegabytesInput,
              1024 * 1024,
              '日志慢盘待写上限',
            ),
            flush_byte_threshold: readObservabilityBytes(
              refs.logFlushKilobytesInput,
              1024,
              '日志攒够大小',
            ),
            flush_max_delay_ms: readObservabilityMilliseconds(
              refs.logFlushSecondsInput,
              '日志最长等待',
            ),
          },
        };
      }

      function collectInterceptPayloadFromForm() {
        const interceptStreaming = Boolean(refs.interceptStreamingInput.checked);
        const interceptNonStreaming = Boolean(refs.interceptNonStreamingInput.checked);
        if (getInterceptRuleModeFromForm() !== 'none' && !interceptStreaming && !interceptNonStreaming) {
          throw new Error('流式与非流式至少选择一个拦截目标。');
        }
        return {
          intercept_rule_mode: getInterceptRuleModeFromForm(),
          intercept_streaming: interceptStreaming,
          intercept_non_streaming: interceptNonStreaming,
          stream_action: getStreamActionFromForm(),
        };
      }

      function collectActiveProbeFormPayload() {
        const targetFamilies = [];
        if (refs.probeTargetFamily54Input.checked) {
          targetFamilies.push('gpt-5.4');
        }
        if (refs.probeTargetFamily55Input.checked) {
          targetFamilies.push('gpt-5.5');
        }
        if (refs.probeTargetFamily56SolInput.checked) {
          targetFamilies.push('gpt-5.6-sol');
        }
        if (refs.probeTargetFamily56TerraInput.checked) {
          targetFamilies.push('gpt-5.6-terra');
        }
        if (refs.probeTargetFamily56LunaInput.checked) {
          targetFamilies.push('gpt-5.6-luna');
        }
        const intervalMinutes = Number.parseInt(refs.probeIntervalMinutesInput.value, 10);
        const safeMinutes = Number.isInteger(intervalMinutes) && intervalMinutes > 0 ? intervalMinutes : 15;
        return {
          enabled: refs.probeAutoEnabledInput.checked,
          interval_ms: safeMinutes * 60 * 1000,
          target_families: targetFamilies,
        };
      }

      function setProbeEnabledValue(enabled) {
        refs.probeEnabledValue.textContent = enabled ? '已开启' : '未开启';
      }

      function syncProbeEnabledValueFromForm() {
        setProbeEnabledValue(Boolean(refs.probeAutoEnabledInput.checked));
      }

      function hasSelectedProbeTargetFamilies() {
        return [
          refs.probeTargetFamily54Input,
          refs.probeTargetFamily55Input,
          refs.probeTargetFamily56SolInput,
          refs.probeTargetFamily56TerraInput,
          refs.probeTargetFamily56LunaInput,
        ].some((input) => input.checked);
      }

      async function persistActiveProbeConfigFromControls() {
        const activeProbePayload = collectActiveProbeFormPayload();
        if (activeProbePayload.enabled && activeProbePayload.target_families.length === 0) {
          throw new Error('开启自动探测前，至少选择一个探测目标模型。');
        }
        const response = await fetch(ui.configPath, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            active_probe: activeProbePayload,
          }),
        });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '保存主动探针配置失败');
        }
        fillStatus(payload, { preferFormEnabled: false });
        fillForm(payload.config || {}, { forceProviderPool: false });
        hasLoadedForm = true;
        await loadLogs(false);
        return payload;
      }

      function fillStatus(payload, options) {
        refs.listenValue.textContent = payload.listen || '-';
        refs.upstreamValue.textContent = payload.config?.upstream_base_url || '-';
        refs.providerValue.textContent = payload.state?.provider_name || '未检测到安装状态';
        refs.codexBaseUrlValue.textContent = payload.state?.codex_current_base_url || '-';
        refs.configPathValue.textContent = payload.paths?.config_path || '-';
        refs.backupPathValue.textContent = payload.state?.latest_backup_path || '-';
        fillMetrics(payload.metrics || {});
        fillModelInsights(payload.model_insights || {});
        fillActiveProbe(payload.active_probe || {}, options);
        renderProviderPoolRuntime(
          payload.provider_pool_runtime || {},
          payload.provider_pool_affinity || {},
        );
        renderProviderPoolHealth(payload.provider_pool_health || {});
      }

      function fillMetrics(metrics) {
        const totalProxyRequestCount = Number(metrics.total_proxy_request_count ?? 0);
        const inspectedResponseCount = Number(metrics.inspected_response_count ?? 0);
        const bypassedProxyRequestCount = Number(metrics.bypassed_proxy_request_count ?? 0);
        const failedProxyRequestCount = Number(metrics.failed_proxy_request_count ?? 0);
        const activeProxyRequestCount = Number(metrics.active_proxy_request_count ?? 0);
        refs.startedAtValue.textContent = formatTimestamp(metrics.started_at);
        refs.proxyRequestCountValue.textContent = String(totalProxyRequestCount);
        refs.inspectedCountValue.textContent = String(inspectedResponseCount);
        refs.matchedCountValue.textContent = String(metrics.matched_response_count ?? 0);
        const reasoningBlockedResponseCount = Number(metrics.reasoning_blocked_response_count ?? 0);
        refs.blockedCountValue.textContent = String(reasoningBlockedResponseCount);
        refs.blockedRatioValue.textContent = formatPercent(
          inspectedResponseCount === 0 ? 0 : reasoningBlockedResponseCount / inspectedResponseCount,
        );
        refs.matchedStreamingCountValue.textContent = String(metrics.matched_streaming_count ?? 0);
        refs.matchedNonStreamingCountValue.textContent = String(metrics.matched_non_streaming_count ?? 0);
        refs.blockedStreamingCountValue.textContent = String(metrics.reasoning_blocked_streaming_count ?? 0);
        refs.blockedNonStreamingCountValue.textContent = String(metrics.reasoning_blocked_non_streaming_count ?? 0);
        refs.retryBlockedStreamingCountValue.textContent = String(metrics.error_retry_blocked_streaming_count ?? 0);
        refs.retryBlockedNonStreamingCountValue.textContent = String(metrics.error_retry_blocked_non_streaming_count ?? 0);
        refs.continuationRecoveryCountValue.textContent = String(metrics.continuation_recovery_count ?? 0);
        refs.continuationRecoverySuccessRatioValue.textContent = formatPercent(
          Number(metrics.continuation_recovery_success_ratio ?? 0),
        );
        const statsDifference = Math.max(0, totalProxyRequestCount - inspectedResponseCount);
        const footnoteParts = [
          '如果“当前 Codex Base URL”已经是本机监听地址，就说明当前 Codex 已经被这个 gateway 接管。统计口径按本次 gateway 启动以来累计。',
          '代理请求总数 = 被检查响应总数 + 未纳入检查的透传请求 + 失败请求 + 进行中的代理请求。',
        ];
        if (
          statsDifference > 0 ||
          bypassedProxyRequestCount > 0 ||
          failedProxyRequestCount > 0 ||
          activeProxyRequestCount > 0
        ) {
          footnoteParts.push(
            '当前差值 ' +
              String(statsDifference) +
              '，其中未纳入检查的透传请求 ' +
              String(bypassedProxyRequestCount) +
              '（' +
              formatPathCounts(metrics.bypassed_proxy_path_counts) +
              '），失败请求 ' +
              String(failedProxyRequestCount) +
              '，进行中的代理请求 ' +
              String(activeProxyRequestCount) +
              '（' +
              formatPathCounts(metrics.active_proxy_path_counts) +
              '）' +
              '。',
          );
        }
        refs.statsFootnote.textContent = footnoteParts.join(' ');
      }

      function fillForm(config, options = {}) {
        refs.reasoningInput.value = Array.isArray(config?.reasoning_equals) ? config.reasoning_equals.join(', ') : '';
        refs.reasoningMatchModeSelect.value = config?.reasoning_match_mode === 'formula_518n_minus_2'
          ? 'formula_518n_minus_2'
          : 'manual';
        const interceptRuleMode = ['reasoning_tokens', 'final_answer_only_high_xhigh', 'none'].includes(
          config?.intercept_rule_mode,
        )
          ? config.intercept_rule_mode
          : 'reasoning_tokens';
        refs.interceptRuleModeSelect.value = interceptRuleMode;
        const streamAction = config?.stream_action === 'continuation_recovery'
          ? 'continuation_recovery'
          : config?.stream_action === 'disconnect'
            ? 'disconnect'
            : 'strict_502';
        refs.streamActionContinuationRecoveryInput.checked = streamAction === 'continuation_recovery';
        refs.streamActionDisconnectInput.checked = streamAction === 'disconnect';
        refs.streamActionStrict502Input.checked = streamAction === 'strict_502';
        refs.interceptStreamingInput.checked = config?.intercept_streaming !== false;
        refs.interceptNonStreamingInput.checked = config?.intercept_non_streaming !== false;
        syncInterceptModeValueFromForm();
        refs.endpointsInput.value = Array.isArray(config?.endpoints) ? config.endpoints.join('\\n') : '';
        refs.maxConcurrentRequestsEnabledInput.checked =
          config?.max_concurrent_requests_enabled !== false;
        refs.maxConcurrentRequestsInput.value = String(config?.max_concurrent_requests ?? 15);
        syncConcurrencyLimitControlsFromForm();
        refs.statusCodeInput.value = config?.non_stream_status_code ?? 502;
        refs.guardRetryAttemptsInput.value = String(config?.guard_retry_attempts ?? 5);
        refs.capacityErrorActionSelect.value = config?.capacity_error_action || 'retry_then_pass_through';
        refs.http429ActionSelect.value = config?.http_429_action || 'retry_then_pass_through';
        const capacityRetry = config?.capacity_retry || {};
        refs.capacityRetryEnabledInput.checked = capacityRetry.enabled !== false;
        refs.capacityRetryMaxRetriesInput.value = String(capacityRetry.max_retries ?? 36000);
        refs.capacityRetryIntervalMsInput.value = String(capacityRetry.interval_ms ?? 30000);
        const http429Retry = config?.http_429_retry || {};
        refs.http429RetryEnabledInput.checked = http429Retry.enabled !== false;
        refs.http429RetryMaxRetriesInput.value = String(http429Retry.max_retries ?? 36000);
        refs.http429RetryIntervalMsInput.value = String(http429Retry.interval_ms ?? 30000);
        const upstreamUnavailableRetry = config?.upstream_unavailable_retry || {};
        refs.upstreamUnavailableRetryEnabledInput.checked = upstreamUnavailableRetry.enabled !== false;
        refs.upstreamUnavailableRetryMaxRetriesInput.value = String(upstreamUnavailableRetry.max_retries ?? 36000);
        refs.upstreamUnavailableRetryIntervalMsInput.value = String(upstreamUnavailableRetry.interval_ms ?? 30000);
        const http4xxRetry = config?.http_4xx_retry || {};
        refs.http4xxRetryEnabledInput.checked = http4xxRetry.enabled !== false;
        refs.http4xxRetryMaxRetriesInput.value = String(http4xxRetry.max_retries ?? 36000);
        refs.http4xxRetryIntervalMsInput.value = String(http4xxRetry.interval_ms ?? 30000);
        const http5xxRetry = config?.http_5xx_retry || {};
        refs.http5xxRetryEnabledInput.checked = http5xxRetry.enabled !== false;
        refs.http5xxRetryMaxRetriesInput.value = String(http5xxRetry.max_retries ?? 36000);
        refs.http5xxRetryIntervalMsInput.value = String(http5xxRetry.interval_ms ?? 30000);
        const errorMessageRetry = config?.error_message_retry || {};
        refs.errorMessageRetryEnabledInput.checked = errorMessageRetry.enabled !== false;
        refs.errorMessageRetryMaxRetriesInput.value = String(errorMessageRetry.max_retries ?? 10);
        refs.errorMessageRetryIntervalMsInput.value = String(errorMessageRetry.interval_ms ?? 30000);
        syncErrorRetryControlsFromForm();
        const latencyGuard = config?.latency_guard || {};
        refs.latencyGuardEnabledInput.checked = Boolean(latencyGuard.enabled);
        refs.firstProgressTimeoutMsInput.value = String(latencyGuard.first_progress_timeout_ms ?? 0);
        refs.firstProgressActionSelect.value = latencyGuard.first_progress_action === 'retry_then_502'
          ? 'retry_then_502'
          : 'return_502';
        refs.totalTimeoutMsInput.value = String(latencyGuard.total_timeout_ms ?? 0);
        syncLatencyGuardControlsFromForm();
        syncInterceptRuleModeFromForm();
        refs.logMatchInput.checked = Boolean(config?.log_match);
        const observability = config?.observability || {};
        const analyticsObservability = observability.analytics || {};
        const interceptErrorsObservability = observability.intercept_errors || {};
        const logsObservability = observability.logs || {};
        refs.observabilityPersistenceModeSelect.value = observability.persistence_mode === 'audit'
          ? 'audit'
          : 'lightweight';
        refs.analyticsFlushSampleThresholdInput.value = String(
          analyticsObservability.flush_sample_threshold ?? 100,
        );
        refs.analyticsFlushMegabytesInput.value = formatObservabilityUnitValue(
          analyticsObservability.flush_byte_threshold ?? 32 * 1024 * 1024,
          1024 * 1024,
        );
        refs.analyticsFlushSecondsInput.value = formatObservabilityUnitValue(
          analyticsObservability.flush_max_delay_ms ?? 10 * 1000,
          1000,
        );
        refs.analyticsMemoryMegabytesInput.value = formatObservabilityUnitValue(
          analyticsObservability.memory_limit_bytes ?? 64 * 1024 * 1024,
          1024 * 1024,
        );
        refs.interceptErrorsFlushRecordThresholdInput.value = String(
          interceptErrorsObservability.flush_record_threshold ?? 20,
        );
        refs.interceptErrorsFlushMegabytesInput.value = formatObservabilityUnitValue(
          interceptErrorsObservability.flush_byte_threshold ?? 1024 * 1024,
          1024 * 1024,
        );
        refs.interceptErrorsFlushSecondsInput.value = formatObservabilityUnitValue(
          interceptErrorsObservability.flush_max_delay_ms ?? 2 * 1000,
          1000,
        );
        refs.interceptErrorsMemoryMegabytesInput.value = formatObservabilityUnitValue(
          interceptErrorsObservability.memory_limit_bytes ?? 16 * 1024 * 1024,
          1024 * 1024,
        );
        refs.logFlushKilobytesInput.value = formatObservabilityUnitValue(
          logsObservability.flush_byte_threshold ?? 64 * 1024,
          1024,
        );
        refs.logFlushSecondsInput.value = formatObservabilityUnitValue(
          logsObservability.flush_max_delay_ms ?? 500,
          1000,
        );
        refs.logMaxFileMegabytesInput.value = formatObservabilityUnitValue(
          logsObservability.max_file_bytes ?? 50 * 1024 * 1024,
          1024 * 1024,
        );
        refs.logRetentionMegabytesInput.value = formatObservabilityUnitValue(
          logsObservability.retention_max_bytes ?? 200 * 1024 * 1024,
          1024 * 1024,
        );
        refs.logQueueMegabytesInput.value = formatObservabilityUnitValue(
          logsObservability.queue_max_bytes ?? 4 * 1024 * 1024,
          1024 * 1024,
        );
        syncObservabilityModeFromForm();
        const activeProbe = config?.active_probe || {};
        const targetFamilies = Array.isArray(activeProbe?.target_families) ? activeProbe.target_families : [];
        refs.probeTargetFamily54Input.checked = targetFamilies.includes('gpt-5.4');
        refs.probeTargetFamily55Input.checked = targetFamilies.includes('gpt-5.5');
        refs.probeTargetFamily56SolInput.checked = targetFamilies.includes('gpt-5.6-sol');
        refs.probeTargetFamily56TerraInput.checked = targetFamilies.includes('gpt-5.6-terra');
        refs.probeTargetFamily56LunaInput.checked = targetFamilies.includes('gpt-5.6-luna');
        refs.probeAutoEnabledInput.checked = Boolean(activeProbe?.enabled);
        const intervalMs = Number(activeProbe?.interval_ms ?? 15 * 60 * 1000);
        refs.probeIntervalMinutesInput.value = String(
          Math.max(1, Math.round(intervalMs / 60000) || 15),
        );
        syncProbeEnabledValueFromForm();
        if (options.forceProviderPool) {
          loadProviderPoolDraft(config);
        }
      }

      function renderEvidenceLogs(evidenceLogs, sampleKey, isOpen) {
        const entries = Array.isArray(evidenceLogs) ? evidenceLogs : [];
        if (entries.length === 0) {
          return '-';
        }
        const lines = entries
          .map((entry) => {
            const prefix = entry?.seq ? '#' + entry.seq + ' ' : '';
            const at = entry?.at ? formatTimestamp(entry.at) : '-';
            const message = entry?.message ? entry.message : '';
            return prefix + at + ' ' + message;
          })
          .join('\\n');
        return '<details class="evidence-details" data-sample-key="' +
          escapeHtml(sampleKey) +
          '"' +
          (isOpen ? ' open' : '') +
          '><summary>查看 ' +
          String(entries.length) +
          ' 条</summary><pre class="evidence-log-output">' +
          escapeHtml(lines) +
          '</pre></details>';
      }

      function collectOpenEvidenceSampleKeys(container) {
        const keys = new Set();
        if (!container || typeof container.querySelectorAll !== 'function') {
          return keys;
        }
        const nodes = container.querySelectorAll('.evidence-details[data-sample-key][open]');
        for (const node of nodes) {
          const sampleKey = typeof node?.getAttribute === 'function'
            ? node.getAttribute('data-sample-key')
            : null;
          if (sampleKey) {
            keys.add(sampleKey);
          }
        }
        return keys;
      }

      function rememberEvidenceSummaryIntent(event, openKeySet) {
        const summary = event?.target && typeof event.target.closest === 'function'
          ? event.target.closest('summary')
          : null;
        if (!summary) {
          return;
        }
        const details = summary.parentElement;
        if (!details || details.tagName !== 'DETAILS' || !details.classList.contains('evidence-details')) {
          return;
        }
        const sampleKey = typeof details.getAttribute === 'function'
          ? details.getAttribute('data-sample-key')
          : null;
        if (!sampleKey) {
          return;
        }
        if (details.open) {
          openKeySet.delete(sampleKey);
        } else {
          openKeySet.add(sampleKey);
        }
      }

      function renderSuspiciousSamples(samples) {
        const rows = Array.isArray(samples) ? samples : [];
        const signature = JSON.stringify(rows);
        if (signature === suspiciousSamplesSignature) {
          return;
        }
        const openKeysFromDom = collectOpenEvidenceSampleKeys(refs.suspiciousSamplesBody);
        openKeysFromDom.forEach((key) => {
          openSuspiciousEvidenceSampleKeys.add(key);
        });

        const validKeys = new Set(rows.map((sample) => buildSampleKey(sample)));
        openSuspiciousEvidenceSampleKeys.forEach((key) => {
          if (!validKeys.has(key)) {
            openSuspiciousEvidenceSampleKeys.delete(key);
          }
        });

        if (rows.length === 0) {
          refs.suspiciousSamplesBody.innerHTML = '<tr><td colspan="12">暂无数据</td></tr>';
          suspiciousSamplesSignature = signature;
          return;
        }
        refs.suspiciousSamplesBody.innerHTML = rows
          .map((sample) => {
            const sampleKey = buildSampleKey(sample);
            return '<tr>' +
            '<td>' + formatTimestamp(sample.ts) + '</td>' +
            '<td>' + (sample.path || '-') + '</td>' +
            '<td>' + (sample.effective_local_model || '-') + '</td>' +
            '<td>' + (sample.upstream_model || '-') + '</td>' +
            '<td>' + (sample.stream_model || '-') + '</td>' +
            '<td>' + (sample.first_observed_model || '-') + '</td>' +
            '<td>' + (sample.last_observed_model || '-') + '</td>' +
            '<td>' + ((sample.observed_models || []).join(', ') || '-') + '</td>' +
            '<td>' + ((sample.observed_fingerprints || []).join(', ') || '-') + '</td>' +
            '<td>' + (sample.anomaly_type || '-') + '</td>' +
            '<td>' + (sample.confidence || '-') + '</td>' +
            '<td>' + renderEvidenceLogs(sample.evidence_logs, sampleKey, openSuspiciousEvidenceSampleKeys.has(sampleKey)) + '</td>' +
          '</tr>';
          })
          .join('');
        suspiciousSamplesSignature = signature;
      }

      function renderProbeSamples(samples) {
        const rows = Array.isArray(samples) ? samples : [];
        const signature = JSON.stringify(rows);
        if (signature === probeSamplesSignature) {
          return;
        }
        const openKeysFromDom = collectOpenEvidenceSampleKeys(refs.probeSamplesBody);
        openKeysFromDom.forEach((key) => {
          openProbeEvidenceSampleKeys.add(key);
        });
        const validKeys = new Set(rows.map((sample) => buildProbeSampleKey(sample)));
        openProbeEvidenceSampleKeys.forEach((key) => {
          if (!validKeys.has(key)) {
            openProbeEvidenceSampleKeys.delete(key);
          }
        });
        if (rows.length === 0) {
          refs.probeSamplesBody.innerHTML = '<tr><td colspan="12">暂无数据</td></tr>';
          probeSamplesSignature = signature;
          return;
        }
        refs.probeSamplesBody.innerHTML = rows
          .map((sample) => {
            const sampleKey = buildProbeSampleKey(sample);
            return '<tr>' +
              '<td>' + formatTimestamp(sample.ts) + '</td>' +
              '<td>' + (sample.probe_type || '-') + '</td>' +
              '<td>' + (sample.target_model || '-') + '</td>' +
              '<td>' + (sample.endpoint_path || '-') + '</td>' +
              '<td>' + (sample.result || '-') + '</td>' +
              '<td>' + (sample.result_type || '-') + '</td>' +
              '<td>' + (sample.confidence || '-') + '</td>' +
              '<td>' + (sample.http_status ?? '-') + '</td>' +
              '<td>' + ((sample.duration_ms ?? '-') + ' ms') + '</td>' +
              '<td>' + (sample.upstream_model || '-') + '</td>' +
              '<td>' + ((sample.observed_fingerprints || []).join(', ') || '-') + '</td>' +
              '<td>' + renderEvidenceLogs(sample.evidence_logs, sampleKey, openProbeEvidenceSampleKeys.has(sampleKey)) + '</td>' +
            '</tr>';
          })
          .join('');
        probeSamplesSignature = signature;
      }

      function renderReasoningBars(container, rows, options) {
        if (!container) {
          return;
        }
        const entries = Array.isArray(rows) ? rows : [];
        if (entries.length === 0) {
          container.innerHTML = options?.emptyText || '暂无数据';
          return;
        }
        const maxCount = Math.max(1, ...entries.map((entry) => Number(entry?.count || 0)));
        container.innerHTML = entries
          .map((entry) => {
            const count = Number(entry?.count || 0);
            const width = Math.max(3, Math.round((count / maxCount) * 100));
            const label = options?.label
              ? options.label(entry)
              : String(entry?.label ?? entry?.value ?? '-');
            return '<div class="signal-bar">' +
              '<span>' + escapeHtml(label) + '</span>' +
              '<span class="signal-bar-track"><span class="signal-bar-fill" style="width: ' + String(width) + '%"></span></span>' +
              '<strong>' + String(count) + '</strong>' +
            '</div>';
          })
          .join('');
      }

      function renderReasoningGroupedTable(container, rows, options) {
        const entries = Array.isArray(rows) ? rows : [];
        if (!container) {
          return;
        }
        if (entries.length === 0) {
          container.innerHTML = '<tr><td colspan="8">暂无数据</td></tr>';
          return;
        }
        container.innerHTML = entries
          .map((entry) => {
            const label = options?.label ? options.label(entry) : '-';
            const avgTps = options?.adjusted
              ? entry.avg_reasoning_adjusted_tps
              : entry.avg_output_tps;
            return '<tr>' +
              '<td>' + escapeHtml(label) + '</td>' +
              '<td>' + String(entry.count ?? 0) + '</td>' +
              '<td>' + formatPercent(Number(entry.ratio ?? 0)) + '</td>' +
              '<td>' + formatPercent(Number(entry.final_answer_only_ratio ?? 0)) + '</td>' +
              '<td>' + formatPercent(Number(entry.commentary_observed_ratio ?? entry.commentary_present_ratio ?? 0)) + '</td>' +
              '<td>' + formatMs(entry.avg_duration_total_ms) + '</td>' +
              '<td>' + formatNumber(avgTps, 2) + '</td>' +
              '<td>' + escapeHtml(formatReasoningTokens(entry.top_reasoning_tokens)) + '</td>' +
            '</tr>';
          })
          .join('');
      }

      function renderReasoningTokenTable(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        latestReasoningTokenRows = entries;
        if (entries.length === 0) {
          refs.reasoningByTokenBody.innerHTML = '<tr><td colspan="8">暂无数据</td></tr>';
          return;
        }
        const limit = Number.parseInt(refs.reasoningTokenTableLimitSelect?.value || '10', 10) || 10;
        refs.reasoningByTokenBody.innerHTML = entries.slice(0, limit)
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.value ?? '-') + '</td>' +
            '<td>' + String(entry.count ?? 0) + '</td>' +
            '<td>' + formatPercent(Number(entry.final_answer_only_ratio ?? 0)) + '</td>' +
            '<td>' + formatPercent(Number(entry.commentary_observed_ratio ?? entry.commentary_present_ratio ?? 0)) + '</td>' +
            '<td>' + formatMs(entry.avg_duration_total_ms) + '</td>' +
            '<td>' + formatNumber(entry.avg_output_tps, 2) + '</td>' +
            '<td>' + formatNumber(entry.avg_time_normalization_deviation, 3) + '</td>' +
            '<td>' + formatTimestamp(entry.last_seen_at) + '</td>' +
          '</tr>')
          .join('');
      }

      function renderReasoningCandidatePatterns(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        latestReasoningCandidatePatternRows = entries;
        if (entries.length === 0) {
          refs.reasoningCandidatePatternsBody.innerHTML = '<tr><td colspan="8">暂无数据</td></tr>';
          return;
        }
        const limit = Number.parseInt(refs.reasoningCandidatePatternLimitSelect?.value || '10', 10) || 10;
        refs.reasoningCandidatePatternsBody.innerHTML = entries.slice(0, limit)
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.pattern_key || '-') + '</td>' +
            '<td>' + String(entry.count ?? 0) + '</td>' +
            '<td>' + formatPercent(Number(entry.ratio ?? 0)) + '</td>' +
            '<td>' + formatMs(entry.avg_duration_total_ms) + '</td>' +
            '<td>' + formatNumber(entry.avg_output_tps, 2) + '</td>' +
            '<td>' + formatNumber(entry.avg_time_normalization_deviation, 3) + '</td>' +
            '<td>' + formatTimestamp(entry.last_seen_at) + '</td>' +
            '<td>' + escapeHtml(entry.status || 'observe_only') + '</td>' +
          '</tr>')
          .join('');
      }

      function renderReasoningRecentSamples(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        latestReasoningRecentSampleRows = entries;
        if (entries.length === 0) {
          refs.reasoningRecentSamplesBody.innerHTML = '<tr><td colspan="13">暂无数据</td></tr>';
          return;
        }
        const limit = Number.parseInt(refs.reasoningRecentSamplesLimitSelect?.value || '10', 10) || 10;
        refs.reasoningRecentSamplesBody.innerHTML = entries.slice(0, limit)
          .map((sample) => {
            const hitText = (sample.matched_current_rule ? '命中' : '未命中') +
              ' / ' +
              (sample.blocked_by_gateway ? '拦截' : '未拦截');
            return '<tr>' +
              '<td>' + formatTimestamp(sample.ts) + '</td>' +
              '<td>' + escapeHtml(sample.path || '-') + '</td>' +
              '<td>' + escapeHtml(sample.request_model || sample.effective_local_model || '-') + '</td>' +
              '<td>' + escapeHtml(sample.effective_local_model_family || sample.request_model_family || '-') + '</td>' +
              '<td>' + escapeHtml(sample.request_reasoning_effort || '-') + '</td>' +
              '<td>' + escapeHtml(sample.reasoning_tokens ?? '-') + '</td>' +
              '<td>' + escapeHtml(sample.output_tokens ?? '-') + '</td>' +
              '<td>' + formatMs(sample.duration_total_ms) + '</td>' +
              '<td>' + formatNumber(sample.output_tps, 2) + '</td>' +
              '<td>' + (sample.final_answer_only ? '是' : '否') + '</td>' +
              '<td>' + ((sample.commentary_observed ?? sample.has_commentary) ? '是' : '否') + '</td>' +
              '<td>' + hitText + '</td>' +
              '<td>' + escapeHtml(String(sample.client_http_status ?? '-') + ' / ' + String(sample.final_action || '-')) + '</td>' +
            '</tr>';
          })
          .join('');
      }

      function parseCsvText(value) {
        return String(value || '')
          .split(/[,\\s]+/)
          .map((entry) => entry.trim())
          .filter(Boolean);
      }

      function parseNumberCsvText(value) {
        return parseCsvText(value)
          .map((entry) => Number.parseInt(entry, 10))
          .filter((entry) => Number.isInteger(entry));
      }

      function renderFeatureCoverage(container, coverage) {
        const entries = Object.entries(coverage || {});
        if (!container) {
          return;
        }
        if (entries.length === 0) {
          container.innerHTML = '<tr><td colspan="2">暂无 field_coverage</td></tr>';
          return;
        }
        container.innerHTML = entries
          .map(([field, ratio]) => '<tr>' +
            '<td>' + escapeHtml(field) + '</td>' +
            '<td>' + formatPercent(Number(ratio || 0)) + '</td>' +
          '</tr>')
          .join('');
      }

      function fillFeatureAnalysis(payload, target) {
        const analysisValue = payload?.analysis_value || '-';
        const conclusion = payload?.conclusion || '-';
        const candidate = payload?.candidate_summary || {};
        const baseline = payload?.baseline_comparison || {};
        const valueText = analysisValue === 'no_analysis_value'
          ? 'no_analysis_value（无分析价值）'
          : analysisValue;
        target.value.textContent = valueText;
        target.conclusion.textContent = conclusion;
        target.candidate.textContent =
          '候选 ' + String(candidate.candidate_count ?? 0) +
          '，占比 ' + formatPercent(Number(candidate.candidate_ratio ?? 0)) +
          '，516 ' + String(candidate.reasoning_516_count ?? 0);
        target.baseline.textContent =
          'baseline ' + String(baseline.baseline_count ?? 0) +
          '，候选时序偏差 ' + formatNumber(baseline.candidate_avg_time_normalization_deviation, 3) +
          ' / 基线 ' + formatNumber(baseline.baseline_avg_time_normalization_deviation, 3);
        renderFeatureCoverage(target.coverage, payload?.field_coverage || {});
      }

      function fillReasoningFeatureAnalysis(payload) {
        fillFeatureAnalysis(payload, {
          value: refs.reasoningAnalysisValue,
          conclusion: refs.reasoningAnalysisConclusion,
          coverage: refs.reasoningAnalysisCoverageBody,
          candidate: refs.reasoningAnalysisCandidateSummaryValue,
          baseline: refs.reasoningAnalysisBaselineValue,
        });
      }

      function buildHistoricalAnalysisFromPreflight(preflight) {
        const analysisValue = preflight?.analysis_value || 'no_analysis_value';
        return {
          analysis_profile: '516_candidate_review_v1',
          analysis_value: analysisValue,
          conclusion:
            analysisValue === 'valuable'
              ? 'not_observed'
              : analysisValue === 'partial'
                ? 'insufficient_fields'
                : 'no_analysis_value',
          field_coverage: preflight?.field_coverage || {},
          candidate_summary: { candidate_count: 0, candidate_ratio: 0 },
          baseline_comparison: { baseline_count: 0 },
        };
      }

      function fillHistoricalFeatureAnalysis(job) {
        const payload = job?.feature_analysis || buildHistoricalAnalysisFromPreflight(job?.preflight);
        fillFeatureAnalysis(payload, {
          value: refs.historicalImportAnalysisValue,
          conclusion: refs.historicalImportAnalysisConclusion,
          coverage: refs.historicalImportCoverageBody,
          candidate: refs.historicalImportCandidateSummaryValue,
          baseline: refs.historicalImportBaselineValue,
        });
      }

      function collectReasoningAnalysisPayload() {
        const commentaryValue = refs.reasoningAnalysisCommentarySelect.value || 'not_observed';
        const finalOnlyValue = refs.reasoningAnalysisFinalOnlySelect.value || 'true';
        return {
          filters: {
            date_from: reasoningBehaviorDateFrom,
            date_to: reasoningBehaviorDateTo,
            model_family: parseCsvText(refs.reasoningAnalysisModelFamilyInput.value),
            reasoning_effort: parseCsvText(refs.reasoningAnalysisEffortInput.value),
            status: refs.reasoningAnalysisStatusSelect.value || 'any',
            include_retries: refs.reasoningAnalysisIncludeRetriesInput.checked,
            include_blocked: refs.reasoningAnalysisIncludeBlockedInput.checked,
          },
          conditions: {
            reasoning_tokens: parseNumberCsvText(refs.reasoningAnalysisTokenInput.value),
            final_answer_only: finalOnlyValue === 'any' ? undefined : finalOnlyValue === 'true',
            commentary_not_observed:
              commentaryValue === 'any' ? undefined : commentaryValue === 'not_observed',
            time_normalization_deviation: 'high',
          },
        };
      }

      async function runReasoningFeatureAnalysis() {
        refs.reasoningAnalyzeButton.disabled = true;
        try {
          const response = await fetch(ui.reasoningBehaviorPath + '/analyze', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(collectReasoningAnalysisPayload()),
            cache: 'no-store',
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || 'reasoning 特征分析失败');
          }
          fillReasoningFeatureAnalysis(payload);
        } finally {
          refs.reasoningAnalyzeButton.disabled = false;
        }
      }

      function fillReasoningBehavior(payload) {
        const summary = payload?.summary || {};
        refs.reasoningTotalSamplesValue.textContent = String(summary.total_samples ?? 0);
        refs.reasoningFinalOnlyRatioValue.textContent = formatPercent(Number(summary.final_answer_only_ratio ?? 0));
        refs.reasoningCommentaryRatioValue.textContent = formatPercent(Number(summary.commentary_observed_ratio ?? summary.commentary_present_ratio ?? 0));
        refs.reasoningAvgDurationValue.textContent = formatMs(summary.avg_duration_total_ms);
        refs.reasoningAvgOutputTpsValue.textContent = formatNumber(summary.avg_output_tps, 2);
        refs.reasoningAvgAdjustedTpsValue.textContent = formatNumber(summary.avg_reasoning_adjusted_tps, 2);
        refs.reasoningExportMeta.textContent =
          summary.wording ||
          '统计结果只表示可观测结构信号，用于发现候选异常特征，不代表最终归因，也不证明模型内部没有思考。final answer only / commentary observed 不是互补关系，剩余样本可能是 tool call、reasoning item 或普通 output 组合。';
        refs.reasoningRangeChip.textContent = formatReasoningBehaviorDateRangeLabel(
          reasoningBehaviorDateFrom,
          reasoningBehaviorDateTo,
        );
        renderReasoningBars(refs.reasoningTopTokensChart, payload?.top_reasoning_tokens || [], {
          emptyText: '暂无 reasoning token 分布',
          label: (entry) => 'token ' + String(entry?.value ?? '-'),
        });
        renderReasoningBars(refs.reasoningOutputTpsChart, payload?.output_tps_buckets || [], {
          emptyText: '暂无 output TPS 分布',
          label: (entry) => String(entry?.label ?? '-'),
        });
        renderReasoningGroupedTable(refs.reasoningByModelFamilyBody, payload?.by_model_family || [], {
          label: (entry) => entry.model_family || '-',
        });
        renderReasoningGroupedTable(refs.reasoningByEffortBody, payload?.by_reasoning_effort || [], {
          label: (entry) => entry.reasoning_effort || '-',
          adjusted: true,
        });
        renderReasoningGroupedTable(
          refs.reasoningByFamilyEffortBody,
          payload?.by_model_family_and_effort || [],
          {
            label: (entry) => entry.group_label || ((entry.model_family || '-') + ' / ' + (entry.reasoning_effort || '-')),
          },
        );
        renderReasoningTokenTable(payload?.by_reasoning_token || []);
        renderReasoningCandidatePatterns(payload?.candidate_patterns || []);
        renderReasoningRecentSamples(payload?.recent_samples || []);
      }

      function formatBytes(value) {
        const number = Number(value || 0);
        if (!Number.isFinite(number) || number <= 0) {
          return '0 B';
        }
        const units = ['B', 'KB', 'MB', 'GB'];
        let size = number;
        let unitIndex = 0;
        while (size >= 1024 && unitIndex < units.length - 1) {
          size /= 1024;
          unitIndex += 1;
        }
        return size.toFixed(unitIndex === 0 ? 0 : 2) + ' ' + units[unitIndex];
      }

      function setHistoricalImportProgress(job, message) {
        const percent = Math.max(0, Math.min(1, Number(job?.progress?.percent || 0)));
        const hasProgress = Boolean(job && (percent > 0 || job.status === 'running' || job.status === 'completed' || job.status === 'failed'));
        if (refs.historicalImportProgress) {
          refs.historicalImportProgress.dataset.progressActive = hasProgress ? 'true' : 'false';
        }
        if (refs.historicalImportProgressFill) {
          refs.historicalImportProgressFill.style.width = String(Math.round(percent * 100)) + '%';
        }
        if (refs.historicalImportProgressText) {
          const processed = Number(job?.progress?.processed_sources || 0);
          const total = Number(job?.progress?.total_sources || 0);
          const step = job?.progress?.current_step || job?.status || 'queued';
          refs.historicalImportProgressText.textContent =
            message ||
            '历史导入 ' + String(step) + '：已处理 ' + String(processed) + ' / ' + String(total) + ' 个数据源，可以继续正常使用 gateway。';
        }
      }

      function renderHistoricalImportSources(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        if (entries.length === 0) {
          refs.historicalImportSourcesBody.innerHTML = '<tr><td colspan="4">暂无数据</td></tr>';
          return;
        }
        refs.historicalImportSourcesBody.innerHTML = entries
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.source_type || '-') + '</td>' +
            '<td>' + escapeHtml(entry.status || '-') + '</td>' +
            '<td>' + escapeHtml(entry.row_count ?? '-') + '</td>' +
            '<td>' + escapeHtml(entry.path || '-') + '</td>' +
          '</tr>')
          .join('');
      }

      function renderHistoricalImportCcModels(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        if (entries.length === 0) {
          refs.historicalImportCcModelsBody.innerHTML = '<tr><td colspan="7">暂无数据</td></tr>';
          return;
        }
        refs.historicalImportCcModelsBody.innerHTML = entries
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.model || '-') + '</td>' +
            '<td>' + escapeHtml(entry.count ?? 0) + '</td>' +
            '<td>' + escapeHtml(entry.success_count ?? 0) + '</td>' +
            '<td>' + escapeHtml(entry.failure_count ?? 0) + '</td>' +
            '<td>' + escapeHtml(entry.input_tokens ?? 0) + '</td>' +
            '<td>' + escapeHtml(entry.output_tokens ?? 0) + '</td>' +
            '<td>' + formatMs(entry.avg_duration_ms) + '</td>' +
          '</tr>')
          .join('');
      }

      function renderHistoricalImportCodexLogs(job) {
        const keywordHits = Array.isArray(job?.codex_logs?.keyword_hits)
          ? job.codex_logs.keyword_hits
          : [];
        const levelRows = Array.isArray(job?.codex_logs?.by_level)
          ? job.codex_logs.by_level.map((entry) => ({
              keyword: 'level:' + String(entry.level || '-'),
              count: entry.count,
            }))
          : [];
        const entries = [...keywordHits, ...levelRows];
        if (entries.length === 0) {
          refs.historicalImportCodexLogsBody.innerHTML = '<tr><td colspan="2">暂无数据</td></tr>';
          return;
        }
        refs.historicalImportCodexLogsBody.innerHTML = entries
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.keyword || '-') + '</td>' +
            '<td>' + escapeHtml(entry.count ?? 0) + '</td>' +
          '</tr>')
          .join('');
      }

      function renderHistoricalImportSessions(rows) {
        const entries = Array.isArray(rows) ? rows : [];
        if (entries.length === 0) {
          refs.historicalImportSessionsBody.innerHTML = '<tr><td colspan="3">暂无数据</td></tr>';
          return;
        }
        refs.historicalImportSessionsBody.innerHTML = entries
          .map((entry) => '<tr>' +
            '<td>' + escapeHtml(entry.path || '-') + '</td>' +
            '<td>' + formatBytes(entry.bytes) + '</td>' +
            '<td>' + formatTimestamp(entry.modified_at) + '</td>' +
          '</tr>')
          .join('');
      }

      function fillHistoricalImport(job) {
        if (!job) {
          setHistoricalImportProgress(
            { progress: { processed_sources: 0, total_sources: 0, percent: 0 } },
            '历史导入分析未开始，可以后台慢慢跑，不影响 gateway 正常代理。',
          );
          refs.historicalImportSummaryValue.textContent = '历史导入分析尚无结果。';
          fillHistoricalFeatureAnalysis(null);
          return;
        }
        setHistoricalImportProgress(job, job.status === 'completed' ? '历史导入分析完成。' : null);
        const summary = job.summary || {};
        refs.historicalImportSummaryValue.textContent =
          '历史导入：数据源 ' + String(summary.source_count ?? 0) +
          '，历史请求 ' + String(summary.total_requests ?? 0) +
          '，成功 ' + String(summary.successful_requests ?? 0) +
          '，失败 ' + String(summary.failed_requests ?? 0) +
          '，输入 token ' + String(summary.total_input_tokens ?? 0) +
          '，输出 token ' + String(summary.total_output_tokens ?? 0) +
          '，平均延迟 ' + formatMs(summary.avg_latency_ms) +
          '，Codex 日志 ' + String(summary.codex_log_rows ?? 0) +
          '，session 文件 ' + String(summary.session_file_count ?? 0) +
          '，session 体积 ' + formatBytes(summary.session_total_bytes) + '。';
        fillHistoricalFeatureAnalysis(job);
        renderHistoricalImportSources(job.sources || []);
        renderHistoricalImportCcModels(job.cc_switch?.by_model || []);
        renderHistoricalImportCodexLogs(job);
        renderHistoricalImportSessions(job.sessions?.top_files || []);
      }

      async function pollHistoricalImportJob(jobId) {
        if (!jobId) {
          return;
        }
        const url = ui.historicalImportPath + '/jobs/' + encodeURIComponent(jobId);
        const response = await fetch(url, { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '历史导入任务状态查询失败');
        }
        const job = payload?.import_job;
        fillHistoricalImport(job);
        if (job?.status === 'completed' || job?.status === 'failed') {
          return;
        }
        historicalImportPollTimer = window.setTimeout(() => {
          pollHistoricalImportJob(jobId).catch((error) => setMessage(error?.message || String(error), 'error'));
        }, 800);
      }

      async function runHistoricalImportAnalysis() {
        if (historicalImportPollTimer) {
          window.clearTimeout(historicalImportPollTimer);
          historicalImportPollTimer = null;
        }
        refs.historicalImportRunButton.disabled = true;
        setHistoricalImportProgress(
          { progress: { processed_sources: 0, total_sources: 0, percent: 0 } },
          '正在创建历史导入后台任务，可以继续正常使用 gateway。',
        );
        try {
          const response = await fetch(ui.historicalImportPath + '/run', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({}),
            cache: 'no-store',
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '历史导入分析启动失败');
          }
          fillHistoricalImport(payload.import_job);
          if (payload?.import_job?.job_id) {
            await pollHistoricalImportJob(payload.import_job.job_id);
          }
        } finally {
          refs.historicalImportRunButton.disabled = false;
        }
      }

      async function loadReasoningBehavior() {
        const url = getReasoningBehaviorRequestUrl(ui.reasoningBehaviorPath);
        const response = await fetch(url.toString(), { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '读取 reasoning 行为统计失败');
        }
        fillReasoningBehavior(payload);
      }

      async function loadLatestHistoricalImport() {
        const response = await fetch(ui.historicalImportPath + '/latest', { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '读取历史导入分析失败');
        }
        fillHistoricalImport(payload.import_job || null);
      }

      function fillModelInsights(modelInsights) {
        refs.modelMatchRatioValue.textContent = formatPercent(modelInsights?.consistency?.match_ratio ?? 0);
        refs.modelMismatchCountValue.textContent = String(modelInsights?.consistency?.mismatched ?? 0);
        refs.lowContextFamilyCountValue.textContent = String(modelInsights?.anomalies?.low_context_family_count ?? 0);
        refs.modelDriftCountValue.textContent = String(modelInsights?.single_request_anomalies?.model_drift_count ?? 0);
        refs.fingerprintDriftCountValue.textContent = String(modelInsights?.single_request_anomalies?.fingerprint_drift_count ?? 0);
        refs.rebuildSuspectedCountValue.textContent = String(modelInsights?.single_request_anomalies?.rebuild_suspected_count ?? 0);
        renderSuspiciousSamples(modelInsights?.suspicious_samples || []);
      }

      function fillActiveProbe(probe, options) {
        const preferFormEnabled = Boolean(options?.preferFormEnabled);
        setProbeEnabledValue(preferFormEnabled ? refs.probeAutoEnabledInput.checked : probe?.enabled);
        refs.probeTargetModelValue.textContent = probe?.last_target_model || '-';
        refs.probeLastRunValue.textContent = formatTimestamp(probe?.last_finished_at);
        refs.probePassCountValue.textContent = String(probe?.pass_count ?? 0);
        refs.probeWarningCountValue.textContent = String(probe?.warning_count ?? 0);
        refs.probeViolationCountValue.textContent = String(probe?.violation_count ?? 0);
        refs.probeTransportErrorCountValue.textContent = String(probe?.transport_error_count ?? 0);
        renderProbeSamples(probe?.recent_samples || []);
      }

      function formatRequestLinkTime(value) {
        const parsed = new Date(value);
        if (Number.isNaN(parsed.getTime())) {
          return '-';
        }
        return parsed.toLocaleTimeString('zh-CN', { hour12: false });
      }

      function getRequestLinkStatusLabel(value) {
        if (value === 'admission_queued' || value === 'queued') {
          return '等待请求名额';
        }
        if (value === 'preparing') {
          return '准备请求';
        }
        if (value === 'dispatch_waiting') {
          return '等待供应商调度';
        }
        if (value === 'retry_waiting') {
          return '等待重试';
        }
        if (value === 'running') {
          return '运行中';
        }
        if (value === 'completed') {
          return '已请求完毕';
        }
        if (value === 'failed') {
          return '请求失败';
        }
        return '状态未知';
      }

      // 成功以最终客户端 HTTP 为准；未知状态保守归入失败，避免异常记录丢失。
      function getRequestLinkGroup(entry) {
        const status = entry?.status;
        if (status === 'queued') {
          return 'queued';
        }
        if (status === 'preparing' || status === 'running') {
          return 'active';
        }
        if (
          status === 'completed' &&
          Number.isInteger(entry?.client_http_status) &&
          entry.client_http_status >= 200 &&
          entry.client_http_status < 400
        ) {
          return 'success';
        }
        return 'failure';
      }

      function getRequestLinkInterceptLabel(value) {
        if (value === 'pending') {
          return '待判定';
        }
        if (value === 'not_intercepted') {
          return '未拦截';
        }
        if (value === 'intercepted') {
          return '已拦截';
        }
        if (value === 'recovered') {
          return '已恢复';
        }
        return '未知';
      }

      function getRequestLinkRequestKindLabel(value) {
        if (value === 'normal') {
          return '普通请求';
        }
        if (value === 'context_compaction') {
          return '上下文压缩请求';
        }
        return value ? '其他请求' : '-';
      }

      function getRequestLinkReasoningEffortLabel(value) {
        const normalized = String(value || '').trim().toLowerCase();
        return ['minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'].includes(normalized)
          ? normalized
          : value
            ? '未知'
            : '-';
      }

      function getRequestLinkFinalActionLabel(value) {
        const labels = {
          pending: '待处理',
          passed: '已透传',
          bypassed: '已旁路透传',
          observe_only: '仅观察',
          blocked: '已阻断',
          request_rejected: '请求被拒绝',
          upstream_fetch_failed: '上游连接失败',
          gateway_error: '网关错误',
          client_disconnected: '客户端已断开',
          disconnect: '连接已断开',
          upstream_stream_terminated: '上游流异常终止',
          response_inspection_limit_exceeded: '响应检查超限',
          response_inspection_limit_disconnected_after_forward: '响应检查超限，转发后断开',
          timeout_disconnected_after_forward: '响应超时，转发后断开',
          continuation_recovery: '续写恢复',
          internal_retry: '内部重试',
          first_progress_timeout_internal_retry: '首次响应进度超时后内部重试',
          first_progress_timeout_returned_502: '首次响应进度超时并返回 502',
          total_timeout_returned_502: '总超时并返回 502',
          capacity_internal_retry: '容量错误后内部重试',
          capacity_passed_through: '容量错误已透传',
          capacity_returned_502: '容量错误并返回 502',
          http_429_internal_retry: '请求过多后内部重试',
          http_429_passed_through: '请求过多响应已透传',
          http_429_returned_502: '请求过多并返回 502',
          upstream_unavailable_internal_retry: '上游不可用后内部重试',
          upstream_unavailable_passed_through: '上游不可用响应已透传',
          upstream_unavailable_returned_502: '上游不可用并返回 502',
          http_4xx_internal_retry: '4xx 响应后内部重试',
          http_4xx_passed_through: '4xx 响应已透传',
          http_4xx_returned_502: '4xx 响应并返回 502',
          http_5xx_internal_retry: '5xx 响应后内部重试',
          http_5xx_passed_through: '5xx 响应已透传',
          http_5xx_returned_502: '5xx 响应并返回 502',
          error_message_internal_retry: 'error.message 错误后内部重试',
          error_message_passed_through: 'error.message 错误已透传',
          error_message_returned_502: 'error.message 错误并返回 502',
        };
        return labels[value] || (value ? '未知动作' : '-');
      }

      function getRequestLinkStatusTone(value) {
        if (value === 'completed') {
          return 'success';
        }
        if (value === 'failed') {
          return 'danger';
        }
        if (value === 'preparing' || value === 'retry_waiting') {
          return 'warning';
        }
        if (value === 'queued' || value === 'admission_queued') {
          return 'warning';
        }
        return value === 'running' || value === 'dispatch_waiting' ? 'info' : 'neutral';
      }

      function getRequestLinkInterceptTone(value) {
        if (value === 'not_intercepted' || value === 'recovered') {
          return 'success';
        }
        if (value === 'intercepted') {
          return 'danger';
        }
        return value === 'pending' ? 'warning' : 'neutral';
      }

      function getRequestLinkHttpTone(value) {
        if (!Number.isInteger(value)) {
          return 'neutral';
        }
        if (value >= 200 && value < 400) {
          return 'success';
        }
        if (value >= 400) {
          return 'danger';
        }
        return value >= 100 ? 'info' : 'neutral';
      }

      function getRequestLinkFinalActionTone(value) {
        const normalized = String(value || '');
        if (!normalized) {
          return 'neutral';
        }
        if (normalized === 'pending') {
          return 'warning';
        }
        if (
          normalized === 'passed' ||
          normalized === 'bypassed' ||
          normalized === 'observe_only' ||
          normalized === 'continuation_recovery'
        ) {
          return 'success';
        }
        if (normalized.includes('retry')) {
          return 'warning';
        }
        if (
          normalized.includes('failed') ||
          normalized.includes('blocked') ||
          normalized.includes('rejected') ||
          normalized.includes('disconnected') ||
          normalized.includes('terminated') ||
          normalized.includes('returned_502') ||
          normalized.includes('limit_exceeded') ||
          normalized.includes('passed_through') ||
          normalized === 'gateway_error' ||
          normalized === 'disconnect'
        ) {
          return 'danger';
        }
        return 'neutral';
      }

      function getRequestLinkExemptReasonLabel(value) {
        if (value === 'context_compaction') {
          return '上下文压缩请求';
        }
        return value ? '其他豁免原因' : '-';
      }

      function formatRequestLinkTokenValue(value) {
        return Number.isInteger(value) && value >= 0 ? String(value) : '-';
      }

      // 将 API 总输入转换为界面显示的非缓存输入。
      function getRequestLinkDisplayedInputTokens(tokenDetails) {
        const inputTokens = Number.isInteger(tokenDetails?.input_tokens) &&
          tokenDetails.input_tokens >= 0
          ? tokenDetails.input_tokens
          : null;
        if (inputTokens === null) {
          return null;
        }
        const cachedInputTokens = Number.isInteger(tokenDetails?.cached_input_tokens) &&
          tokenDetails.cached_input_tokens >= 0
          ? tokenDetails.cached_input_tokens
          : null;
        return cachedInputTokens === null
          ? inputTokens
          : Math.max(0, inputTokens - cachedInputTokens);
      }

      function formatRequestLinkTps(value) {
        return typeof value === 'number' && Number.isFinite(value)
          ? value.toFixed(2) + ' t/s'
          : '-';
      }

      // Token 标签只保留上游实际提供的字段。
      function getRequestLinkTokenItems(tokenDetails) {
        const tokens = tokenDetails || {};
        const values = [
          ['input', '输入', getRequestLinkDisplayedInputTokens(tokens), 'info'],
          ['cached_input', '缓存输入', tokens.cached_input_tokens, 'success'],
          ['cache_creation', '缓存创建', tokens.cache_creation_input_tokens, 'warning'],
          ['reasoning', '推理Token', tokens.reasoning_tokens, 'info'],
          ['output', '输出', tokens.output_tokens, 'success'],
          ['total', '总计', tokens.total_tokens, 'neutral'],
        ];
        return values
          .filter(([, , value]) => Number.isInteger(value) && value >= 0)
          .map(([kind, label, value, tone]) => ({ kind, label, value, tone }));
      }

      function formatRequestLinkTokensChinese(tokenDetails) {
        return getRequestLinkTokenItems(tokenDetails)
          .map((item) => item.label + ' ' + String(item.value))
          .join(' / ');
      }

      function formatRequestLinkTpsChinese(value) {
        return typeof value === 'number' && Number.isFinite(value)
          ? value.toFixed(2) + ' t/s'
          : '-';
      }

      function formatRequestLinkDurationChinese(entry) {
        let durationMs = typeof entry?.duration_ms === 'number' ? entry.duration_ms : null;
        if (
          durationMs === null &&
          (entry?.status === 'preparing' || entry?.status === 'running')
        ) {
          const startedAtMs = new Date(entry?.started_at || entry?.at).getTime();
          if (Number.isFinite(startedAtMs)) {
            durationMs = Math.max(0, Date.now() - startedAtMs);
          }
        }
        if (!Number.isFinite(durationMs)) {
          return '-';
        }
        return durationMs < 1000
          ? String(Math.round(durationMs)) + ' 毫秒'
          : (durationMs / 1000).toFixed(durationMs < 10000 ? 1 : 0) + ' 秒';
      }

      function formatRequestLinkHttpChinese(entry) {
        const clientStatus = Number.isInteger(entry?.client_http_status)
          ? '客户端 ' + String(entry.client_http_status)
          : null;
        const upstreamStatus = Number.isInteger(entry?.upstream_http_status)
          ? '上游 ' + String(entry.upstream_http_status)
          : null;
        return [clientStatus, upstreamStatus].filter(Boolean).join(' / ') || '-';
      }

      function formatRequestLinkDuration(entry) {
        let durationMs = typeof entry?.duration_ms === 'number' ? entry.duration_ms : null;
        if (
          durationMs === null &&
          (entry?.status === 'preparing' || entry?.status === 'running')
        ) {
          const startedAtMs = new Date(entry?.started_at || entry?.at).getTime();
          if (Number.isFinite(startedAtMs)) {
            durationMs = Math.max(0, Date.now() - startedAtMs);
          }
        }
        if (!Number.isFinite(durationMs)) {
          return '-';
        }
        return durationMs < 1000
          ? String(Math.round(durationMs)) + ' ms'
          : (durationMs / 1000).toFixed(durationMs < 10000 ? 1 : 0) + ' s';
      }

      function createRequestLinkCell(className, label, value) {
        const cell = document.createElement('div');
        cell.className = 'request-link-cell ' + className;
        // 空摘要保留网格占位，但不渲染移动端字段标签。
        if (value === '') {
          cell.setAttribute('aria-hidden', 'true');
          return cell;
        }
        const cellLabel = document.createElement('span');
        cellLabel.className = 'request-link-cell-label';
        cellLabel.textContent = label;
        const cellValue = document.createElement('strong');
        cellValue.textContent = value;
        cell.append(cellLabel, cellValue);
        return cell;
      }

      // 列表摘要复用请求模型，并将可用思考强度显示为独立圆角标签。
      function createRequestLinkModelCell(entry) {
        const cell = document.createElement('div');
        cell.className = 'request-link-cell request-link-model-cell';
        const cellLabel = document.createElement('span');
        cellLabel.className = 'request-link-cell-label';
        cellLabel.textContent = '模型 / 思考强度';

        const model = document.createElement('strong');
        model.className = 'request-link-model-name';
        const modelName = typeof entry?.model === 'string' ? entry.model.trim() : '';
        model.textContent = modelName || '-';
        model.title = modelName || '-';
        cell.append(cellLabel, model);

        const reasoningEffort = getRequestLinkReasoningEffortLabel(entry?.reasoning_effort);
        if (reasoningEffort !== '-') {
          const effortBadge = createRequestLinkBadge(
            reasoningEffort,
            'warning',
            'request-link-reasoning-effort-badge',
          );
          effortBadge.dataset.kind = 'reasoning_effort';
          cell.appendChild(effortBadge);
        }
        return cell;
      }

      function createRequestLinkBadge(value, tone, className) {
        const badge = document.createElement('span');
        badge.className = 'request-link-badge' + (className ? ' ' + className : '');
        badge.dataset.tone = tone || 'neutral';
        badge.textContent = value === null || value === undefined || value === ''
          ? '-'
          : String(value);
        return badge;
      }

      function createRequestLinkTokenBadges(tokenDetails) {
        const badges = document.createElement('div');
        badges.className = 'request-link-token-badges';
        for (const item of getRequestLinkTokenItems(tokenDetails)) {
          const badge = createRequestLinkBadge(
            item.label + ' ' + String(item.value),
            item.tone,
            'request-link-token-badge',
          );
          badge.dataset.kind = item.kind;
          badges.appendChild(badge);
        }
        return badges;
      }

      function createRequestLinkTokenCell(tokenDetails) {
        const cell = document.createElement('div');
        cell.className = 'request-link-cell request-link-token-cell';
        const badges = createRequestLinkTokenBadges(tokenDetails);
        if (badges.children.length === 0) {
          cell.setAttribute('aria-hidden', 'true');
          return cell;
        }
        const cellLabel = document.createElement('span');
        cellLabel.className = 'request-link-cell-label';
        cellLabel.textContent = 'Token 明细';
        cell.append(cellLabel, badges);
        return cell;
      }

      function createRequestLinkHttpBadges(entry) {
        const badges = document.createElement('div');
        badges.className = 'request-link-http-badges';
        for (const [side, label, status] of [
          ['client', '客户端', entry?.client_http_status],
          ['upstream', '上游', entry?.upstream_http_status],
        ]) {
          if (!Number.isInteger(status)) {
            continue;
          }
          const badge = createRequestLinkBadge(
            label + ' ' + String(status),
            getRequestLinkHttpTone(status),
            'request-link-http-badge',
          );
          badge.dataset.side = side;
          badges.appendChild(badge);
        }
        if (badges.children.length === 0) {
          badges.classList.add('request-link-http-empty');
          badges.textContent = '-';
        }
        return badges;
      }

      // 为列表状态码创建客户端和上游两个独立标签。
      function createRequestLinkHttpCell(entry) {
        const cell = document.createElement('div');
        cell.className = 'request-link-cell request-link-http-cell';
        const cellLabel = document.createElement('span');
        cellLabel.className = 'request-link-cell-label';
        cellLabel.textContent = '状态码';
        const badges = createRequestLinkHttpBadges(entry);
        cell.append(cellLabel, badges);
        return cell;
      }

      // 三张表共用同一行结构，保持详情入口与摘要字段一致。
      function createRequestLinkItem(entry) {
        const item = document.createElement('li');
        item.className = 'request-link-item';

        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'request-link-button';
        button.setAttribute('data-request-link-seq', String(entry?.seq ?? ''));
        button.setAttribute(
          'aria-label',
          '查看请求 ' + String(entry?.seq ?? '-') + ' 的详细信息',
        );

        const statusCell = document.createElement('div');
        statusCell.className = 'request-link-status-cell';
        const status = document.createElement('span');
        status.className = 'request-link-status';
        const requestPhase = entry?.phase || entry?.status;
        status.dataset.state = String(requestPhase || 'unknown');
        status.textContent = getRequestLinkStatusLabel(requestPhase);
        statusCell.appendChild(status);

        const requestMain = document.createElement('div');
        requestMain.className = 'request-link-main';
        const requestMainHead = document.createElement('div');
        requestMainHead.className = 'request-link-main-head';
        const time = document.createElement('time');
        time.className = 'request-link-time';
        time.dateTime = typeof entry?.at === 'string' ? entry.at : '';
        time.title = entry?.at ? formatTimestamp(entry.at) : '-';
        time.textContent = formatRequestLinkTime(entry?.at);

        const method = document.createElement('span');
        method.className = 'request-link-method';
        method.textContent = String(entry?.method || '-');
        const url = document.createElement('code');
        url.className = 'request-link-url';
        url.textContent = String(entry?.url || '-');
        url.title = String(entry?.url || '-');
        const session = document.createElement('span');
        session.className = 'request-link-session';
        const sessionId = typeof entry?.session_id === 'string'
          ? entry.session_id.trim()
          : '';
        if (sessionId) {
          const boundedSessionId = sessionId.length > 28
            ? sessionId.slice(0, 16) + '...' + sessionId.slice(-8)
            : sessionId;
          session.textContent = 'Session ' + boundedSessionId;
          session.title = sessionId;
        }
        requestMainHead.append(method, time);
        requestMain.append(url);
        if (sessionId) {
          requestMain.appendChild(session);
        }
        requestMain.appendChild(requestMainHead);

        const interceptCell = document.createElement('div');
        interceptCell.className = 'request-link-intercept-cell';
        const intercept = document.createElement('span');
        intercept.className = 'request-link-intercept';
        intercept.dataset.state = String(entry?.intercept_status || 'pending');
        intercept.textContent = getRequestLinkInterceptLabel(entry?.intercept_status);
        interceptCell.appendChild(intercept);

        const attemptCount = Number.isInteger(entry?.attempt_count)
          ? entry.attempt_count
          : 0;
        const retryCount = Number.isInteger(entry?.retry_count)
          ? entry.retry_count
          : 0;
        const attemptText = retryCount > 0
          ? String(attemptCount) + ' / R' + String(retryCount)
          : String(attemptCount);

        button.append(
          requestMain,
          createRequestLinkModelCell(entry),
          statusCell,
          interceptCell,
          createRequestLinkHttpCell(entry),
          createRequestLinkCell('request-link-attempt-cell', '尝试', attemptText),
          createRequestLinkTokenCell(entry?.token_details),
          createRequestLinkCell(
            'request-link-tps-cell',
            '输出速率',
            formatRequestLinkTpsChinese(entry?.output_tps),
          ),
          createRequestLinkCell(
            'request-link-duration-cell',
            '耗时',
            formatRequestLinkDurationChinese(entry),
          ),
        );

        item.appendChild(button);
        return item;
      }

      function formatRequestLinkQueueWait(value) {
        const waitMs = Number(value);
        if (!Number.isFinite(waitMs) || waitMs < 0) {
          return '-';
        }
        return waitMs < 1000
          ? String(Math.round(waitMs)) + ' 毫秒'
          : (waitMs / 1000).toFixed(waitMs < 10000 ? 1 : 0) + ' 秒';
      }

      function createQueuedRequestLinkCell(label, value, className) {
        const cell = document.createElement('div');
        cell.className = 'queued-request-link-cell' + (className ? ' ' + className : '');
        const caption = document.createElement('span');
        caption.className = 'queued-request-link-label';
        caption.textContent = label;
        const content = document.createElement('strong');
        content.textContent = value === null || value === undefined || value === ''
          ? '-'
          : String(value);
        cell.append(caption, content);
        return cell;
      }

      // 排队行不用通用请求详情行，避免展示尚未读取的模型、Token 和 attempt 伪值。
      function createQueuedRequestLinkItem(entry) {
        const item = document.createElement('li');
        item.className = 'queued-request-link-item';
        const row = document.createElement('div');
        row.className = 'queued-request-link-row';

        const requestCell = document.createElement('div');
        requestCell.className = 'queued-request-link-request';
        const requestLabel = document.createElement('span');
        requestLabel.className = 'queued-request-link-label';
        requestLabel.textContent = '请求';
        const requestHead = document.createElement('div');
        requestHead.className = 'queued-request-link-request-head';
        const method = document.createElement('span');
        method.className = 'request-link-method';
        method.textContent = String(entry?.method || '-');
        const queuedTime = document.createElement('time');
        queuedTime.className = 'request-link-time';
        queuedTime.dateTime = typeof entry?.queued_at === 'string' ? entry.queued_at : '';
        queuedTime.title = entry?.queued_at ? formatTimestamp(entry.queued_at) : '-';
        queuedTime.textContent = formatRequestLinkTime(entry?.queued_at || entry?.at);
        const url = document.createElement('code');
        url.className = 'queued-request-link-url';
        url.textContent = String(entry?.url || '-');
        url.title = String(entry?.url || '-');
        requestHead.append(method, queuedTime);
        requestCell.append(requestLabel, requestHead, url);

        const statusCell = document.createElement('div');
        statusCell.className = 'queued-request-link-cell';
        const statusLabel = document.createElement('span');
        statusLabel.className = 'queued-request-link-label';
        statusLabel.textContent = '状态';
        const status = document.createElement('span');
        status.className = 'request-link-status';
        status.dataset.state = String(entry?.status || 'queued');
        status.textContent = getRequestLinkStatusLabel(entry?.status || 'queued');
        statusCell.append(statusLabel, status);

        const queuePosition = Number.isInteger(entry?.queue_position) && entry.queue_position > 0
          ? '第 ' + String(entry.queue_position) + ' 位'
          : '-';
        row.append(
          requestCell,
          statusCell,
          createQueuedRequestLinkCell('位置', queuePosition),
          createQueuedRequestLinkCell('已等待', formatRequestLinkQueueWait(entry?.queue_wait_ms)),
          createQueuedRequestLinkCell('进入队列时间', formatTimestamp(entry?.queued_at)),
        );
        item.appendChild(row);
        return item;
      }

      function renderQueuedRequestLinks(payload) {
        if (
          !refs.requestLinksQueuedList ||
          !refs.requestLinksQueuedCount ||
          !refs.requestLinksQueuePageMeta ||
          !refs.requestLinksQueuePreviousButton ||
          !refs.requestLinksQueueNextButton
        ) {
          return;
        }
        const entries = Array.isArray(payload?.queued_entries) ? payload.queued_entries : [];
        const queuedCount = Number.isInteger(payload?.queued_count)
          ? Math.max(0, payload.queued_count)
          : entries.length;
        const queueOffset = Number.isInteger(payload?.queue_offset) && payload.queue_offset >= 0
          ? payload.queue_offset
          : requestLinksQueueOffset;
        const queueLimit = Number.isInteger(payload?.queue_limit) && payload.queue_limit >= 1
          ? Math.min(100, payload.queue_limit)
          : requestLinksQueuePageSize;
        const omittedBefore = Number.isInteger(payload?.queue_omitted_before)
          ? Math.max(0, payload.queue_omitted_before)
          : Math.min(queueOffset, queuedCount);
        const omittedAfter = Number.isInteger(payload?.queue_omitted_after)
          ? Math.max(0, payload.queue_omitted_after)
          : Math.max(0, queuedCount - omittedBefore - entries.length);
        requestLinksQueueOffset = queueOffset;
        requestLinksQueueLimit = queueLimit;
        refs.requestLinksQueuedCount.textContent = String(queuedCount);
        refs.requestLinksQueuedList.textContent = '';
        if (entries.length === 0) {
          const emptyItem = document.createElement('li');
          emptyItem.className = 'request-link-empty';
          emptyItem.textContent = queuedCount === 0
            ? '当前没有排队请求。'
            : '当前页没有排队请求。';
          refs.requestLinksQueuedList.appendChild(emptyItem);
        } else {
          for (const entry of entries) {
            refs.requestLinksQueuedList.appendChild(createQueuedRequestLinkItem(entry));
          }
        }
        if (queuedCount === 0) {
          refs.requestLinksQueuePageMeta.textContent = '当前没有排队请求。';
        } else if (entries.length === 0) {
          refs.requestLinksQueuePageMeta.textContent =
            '当前页没有条目，共 ' + String(queuedCount) + ' 条排队请求。';
        } else {
          refs.requestLinksQueuePageMeta.textContent =
            '第 ' + String(queueOffset + 1) + '-' + String(queueOffset + entries.length) +
            ' 条，共 ' + String(queuedCount) + ' 条。';
        }
        refs.requestLinksQueuePreviousButton.disabled = omittedBefore === 0;
        refs.requestLinksQueueNextButton.disabled = omittedAfter === 0;
      }

      function renderRequestLinks(payload) {
        if (
          !refs.requestLinksMeta ||
          !refs.requestLinksTables ||
          !refs.requestLinksActiveList ||
          !refs.requestLinksSuccessList ||
          !refs.requestLinksFailureList
        ) {
          return;
        }
        const entries = Array.isArray(payload?.entries)
          ? payload.entries.slice().reverse()
          : [];
        const requestLinkGroups = {
          active: {
            list: refs.requestLinksActiveList,
            count: refs.requestLinksActiveCount,
            emptyText: '当前没有正在请求。',
            entries: [],
          },
          success: {
            list: refs.requestLinksSuccessList,
            count: refs.requestLinksSuccessCount,
            emptyText: '当前没有成功请求。',
            entries: [],
          },
          failure: {
            list: refs.requestLinksFailureList,
            count: refs.requestLinksFailureCount,
            emptyText: '当前没有失败请求。',
            entries: [],
          },
        };

        for (const entry of entries) {
          const groupKey = getRequestLinkGroup(entry);
          if (groupKey !== 'queued') {
            requestLinkGroups[groupKey].entries.push(entry);
          }
        }

        const activeCount = Number.isInteger(payload?.active_count)
          ? Math.max(0, payload.active_count)
          : requestLinkGroups.active.entries.length;
        if (refs.requestLinksActiveProxyCount) {
          const limitEnabled = payload?.concurrency_limit_enabled === true;
          const concurrencyLimit = Number.isInteger(payload?.concurrency_limit)
            ? String(payload.concurrency_limit)
            : '-';
          refs.requestLinksActiveProxyCount.textContent =
            String(activeCount) + ' / ' + (limitEnabled ? concurrencyLimit : '不限');
        }

        for (const group of Object.values(requestLinkGroups)) {
          group.list.textContent = '';
          if (group.count) {
            group.count.textContent = String(
              group === requestLinkGroups.active ? activeCount : group.entries.length,
            );
          }
          if (group.entries.length === 0) {
            const emptyItem = document.createElement('li');
            emptyItem.className = 'request-link-empty';
            emptyItem.textContent = group.emptyText;
            group.list.appendChild(emptyItem);
            continue;
          }
          for (const entry of group.entries) {
            group.list.appendChild(createRequestLinkItem(entry));
          }
        }

        renderQueuedRequestLinks(payload);

        const totalEntries = Number.isInteger(payload?.total_entries)
          ? payload.total_entries
          : entries.length;
        const latestSeq = Number.isInteger(payload?.latest_seq)
          ? payload.latest_seq
          : 0;
        refs.requestLinksMeta.removeAttribute('data-tone');
        refs.requestLinksMeta.textContent =
          '已保留 ' +
          String(totalEntries) +
          ' 条请求，当前全部显示 ' +
          String(entries.length) +
          ' 条；正在请求 ' +
          String(activeCount) +
          '，成功 ' +
          String(requestLinkGroups.success.entries.length) +
          '，失败 ' +
          String(requestLinkGroups.failure.entries.length) +
          '，排队 ' +
          String(Number.isInteger(payload?.queued_count) ? payload.queued_count : 0) +
          '，最新序号 ' +
          String(latestSeq) +
          '。';
      }

      function getInterceptErrorOutcomeLabel(value) {
        if (value === 'recovered') {
          return '已恢复';
        }
        if (value === 'failed') {
          return '请求失败';
        }
        return '结果未知';
      }

      function getInterceptErrorOutcomeTone(value) {
        if (value === 'recovered') {
          return 'success';
        }
        if (value === 'failed') {
          return 'danger';
        }
        return 'warning';
      }

      function formatInterceptErrorHttp(record) {
        const clientStatus = Number.isInteger(record?.client_http_status)
          ? '客户端 ' + String(record.client_http_status)
          : null;
        const upstreamStatus = Number.isInteger(record?.upstream_http_status)
          ? '上游 ' + String(record.upstream_http_status)
          : null;
        return [clientStatus, upstreamStatus].filter(Boolean).join(' / ') || '-';
      }

      function formatInterceptErrorPolicy(record) {
        const parts = [];
        if (record?.policy_trigger) {
          parts.push(String(record.policy_trigger));
        }
        if (record?.policy_action) {
          parts.push(String(record.policy_action));
        }
        if (record?.retry_trigger) {
          const delay = Number.isInteger(record?.retry_delay_ms)
            ? ' ' + String(record.retry_delay_ms) + 'ms'
            : '';
          parts.push('retry ' + String(record.retry_trigger) + delay);
        }
        if (record?.timeout_phase) {
          parts.push('timeout ' + String(record.timeout_phase));
        }
        return parts.join(' / ') || '-';
      }

      function createInterceptErrorSummaryCell(label, value, options) {
        const cell = document.createElement('span');
        cell.className = 'intercept-error-summary-cell';
        const caption = document.createElement('span');
        caption.className = 'intercept-error-summary-label';
        caption.textContent = label;
        const content = document.createElement('strong');
        content.textContent = value === null || value === undefined || value === ''
          ? '-'
          : String(value);
        if (options?.title) {
          content.title = String(options.title);
        }
        if (options?.session) {
          content.className = 'intercept-error-session';
        }
        cell.append(caption, content);
        return cell;
      }

      function createInterceptErrorContentSection(content) {
        const section = document.createElement('section');
        section.className = 'request-link-detail-section';
        const heading = document.createElement('h4');
        heading.textContent = '上游返回报错内容';
        section.appendChild(heading);
        if (!content) {
          const empty = document.createElement('p');
          empty.className = 'request-link-detail-loading';
          empty.textContent = '该次拦截没有可展示的上游返回内容。';
          section.appendChild(empty);
          return section;
        }
        const meta = document.createElement('p');
        meta.className = 'request-link-content-meta';
        const metaParts = [
          content.content_type || '内容类型未知',
          Number.isInteger(content.captured_bytes) && Number.isInteger(content.byte_length)
            ? content.truncated
              ? '已保留 ' + String(content.captured_bytes) + ' / 原始 ' + String(content.byte_length) + ' 字节'
              : String(content.byte_length) + ' 字节'
            : '大小未知',
          content.complete ? '传输已结束' : '传输尚未结束',
          '未脱敏内容',
        ];
        if (content.truncated) {
          metaParts.push('内容已截断');
        }
        if (content.binary) {
          metaParts.push('二进制内容');
        }
        for (const value of metaParts) {
          const item = document.createElement('span');
          item.textContent = value;
          meta.appendChild(item);
        }
        const viewer = document.createElement('pre');
        viewer.className = 'request-link-content-viewer';
        viewer.textContent = formatRequestLinkContentText(content) || '（空内容）';
        section.append(meta, viewer);
        return section;
      }

      function openInterceptErrorContent(record) {
        if (!refs.requestLinkDetailDialog || !refs.requestLinkDetailBody) {
          return;
        }
        openRequestLinkDetailSeq = null;
        requestLinkDetailLoadSequence += 1;
        if (!refs.requestLinkDetailDialog.open) {
          if (typeof refs.requestLinkDetailDialog.showModal === 'function') {
            refs.requestLinkDetailDialog.showModal();
          } else {
            refs.requestLinkDetailDialog.setAttribute('open', '');
          }
        }
        refs.requestLinkDetailTitle.textContent = '拦截报错返回内容';
        refs.requestLinkDetailMeta.textContent =
          String(record?.classification || '-') + ' · ' + formatTimestamp(record?.occurred_at);
        refs.requestLinkDetailBody.textContent = '';
        refs.requestLinkDetailBody.appendChild(
          createInterceptErrorContentSection(record?.upstream_error_content),
        );
      }

      function createInterceptErrorGroup(group) {
        const details = document.createElement('details');
        details.className = 'intercept-error-group';
        const groupKey = String(group?.group_key || '');
        details.dataset.interceptErrorGroupKey = groupKey;
        details.open = openInterceptErrorGroupKeys.has(groupKey);
        details.addEventListener('toggle', () => {
          if (!groupKey) {
            return;
          }
          if (details.open) {
            openInterceptErrorGroupKeys.add(groupKey);
          } else {
            openInterceptErrorGroupKeys.delete(groupKey);
          }
        });

        const summary = document.createElement('summary');
        const sessionId = typeof group?.session_id === 'string' && group.session_id
          ? group.session_id
          : null;
        const groupIdentity = sessionId ||
          ('未识别会话 · ' + String(group?.gateway_request_id || '-'));
        summary.append(
          createInterceptErrorSummaryCell('Session', groupIdentity, {
            session: true,
            title: groupIdentity,
          }),
          createInterceptErrorSummaryCell('错误数', group?.total_errors ?? 0),
          createInterceptErrorSummaryCell('最近时间', formatTimestamp(group?.latest_at)),
          createInterceptErrorSummaryCell(
            '最近分类 / 结果',
            String(group?.latest_classification || '-') + ' / ' +
              getInterceptErrorOutcomeLabel(group?.latest_outcome),
          ),
          createInterceptErrorSummaryCell('最近模型', group?.latest_model || '-'),
        );
        details.appendChild(summary);

        const records = Array.isArray(group?.records) ? group.records : [];
        const meta = document.createElement('p');
        meta.className = 'intercept-error-records-meta';
        meta.textContent =
          '共 ' + String(group?.total_errors ?? records.length) +
          ' 条，当前返回 ' + String(group?.returned_errors ?? records.length) +
          ' 条' +
          (Number(group?.omitted_errors || 0) > 0
            ? '，另有 ' + String(group.omitted_errors) + ' 条未返回。'
            : '。');
        details.appendChild(meta);

        const wrap = document.createElement('div');
        wrap.className = 'intercept-error-records-wrap';
        const table = document.createElement('table');
        table.className = 'intercept-error-records-table';
        const head = document.createElement('thead');
        const headRow = document.createElement('tr');
        for (const label of [
          '时间',
          'Turn ID',
          'Gateway Request',
          'Attempt',
          '分类',
          'HTTP',
          '策略 / 重试',
          '推理Token',
          'Attempt 动作',
          '外层结果',
          '返回内容',
        ]) {
          const cell = document.createElement('th');
          cell.scope = 'col';
          cell.textContent = label;
          headRow.appendChild(cell);
        }
        head.appendChild(headRow);
        const body = document.createElement('tbody');
        for (const [recordIndex, record] of records.entries()) {
          const row = document.createElement('tr');
          row.dataset.interceptErrorGroupKey = groupKey;
          row.dataset.interceptErrorRecordIndex = String(recordIndex);
          const attemptLabel = Number.isInteger(record?.attempt_number)
            ? '#' + String(record.attempt_number) + ' · ' + String(record?.attempt_id || '-')
            : String(record?.attempt_id || '-');
          const values = [
            formatTimestamp(record?.occurred_at),
            record?.turn_id || '-',
            record?.gateway_request_id || '-',
            attemptLabel,
            record?.classification || '-',
            formatInterceptErrorHttp(record),
            formatInterceptErrorPolicy(record),
            Number.isInteger(record?.reasoning_tokens)
              ? '推理Token ' + String(record.reasoning_tokens)
              : '-',
            getRequestLinkFinalActionLabel(record?.attempt_final_action),
          ];
          for (const value of values) {
            const cell = document.createElement('td');
            cell.textContent = String(value);
            row.appendChild(cell);
          }
          const outcomeCell = document.createElement('td');
          outcomeCell.appendChild(createRequestLinkBadge(
            getInterceptErrorOutcomeLabel(record?.request_outcome),
            getInterceptErrorOutcomeTone(record?.request_outcome),
          ));
          row.appendChild(outcomeCell);
          const contentCell = document.createElement('td');
          if (record?.upstream_error_content) {
            const trigger = document.createElement('button');
            trigger.className = 'secondary intercept-error-content-button';
            trigger.type = 'button';
            trigger.dataset.interceptErrorContent = 'true';
            trigger.textContent = '查看返回';
            contentCell.appendChild(trigger);
          } else {
            contentCell.textContent = '-';
          }
          row.appendChild(contentCell);
          body.appendChild(row);
        }
        table.append(head, body);
        wrap.appendChild(table);
        details.appendChild(wrap);
        return details;
      }

      function renderInterceptErrors(payload) {
        if (!refs.interceptErrorsMeta || !refs.interceptErrorsList) {
          return;
        }
        const groups = Array.isArray(payload?.groups) ? payload.groups : [];
        refs.interceptErrorsMeta.removeAttribute('data-tone');
        refs.interceptErrorsList.textContent = '';
        latestInterceptErrorGroups.clear();
        const metaParts = [
          '保留 ' + String(payload?.retention_days ?? 7) +
            ' 天 / 最多 ' + String(payload?.max_records ?? 2000) + ' 条',
          '共 ' + String(payload?.total_records ?? 0) + ' 条错误',
          String(payload?.total_groups ?? groups.length) + ' 个会话组',
        ];
        if (Number(payload?.omitted_groups || 0) > 0) {
          metaParts.push('另有 ' + String(payload.omitted_groups) + ' 个组未返回');
        }
        const omittedErrors = groups.reduce(
          (total, group) => total + Math.max(0, Number(group?.omitted_errors || 0)),
          0,
        );
        if (omittedErrors > 0) {
          metaParts.push('组内另有 ' + String(omittedErrors) + ' 条未返回');
        }
        if (Number(payload?.pruned_records || 0) > 0) {
          metaParts.push('本进程已淘汰 ' + String(payload.pruned_records) + ' 条');
        }
        if (payload?.pending_write === true) {
          metaParts.push('最新变更正在持久化');
        }
        if (payload?.persistence_status === 'degraded') {
          metaParts.push('持久化暂时异常，当前数据可能仅存在内存');
          refs.interceptErrorsMeta.setAttribute('data-tone', 'error');
        }
        refs.interceptErrorsMeta.textContent = metaParts.join('；') + '。';

        if (groups.length === 0) {
          const empty = document.createElement('p');
          empty.className = 'intercept-errors-empty';
          empty.textContent = '最近 7 天没有拦截报错';
          refs.interceptErrorsList.appendChild(empty);
          return;
        }
        for (const group of groups) {
          const groupKey = String(group?.group_key || '');
          if (groupKey) {
            latestInterceptErrorGroups.set(groupKey, group);
          }
          refs.interceptErrorsList.appendChild(createInterceptErrorGroup(group));
        }
      }

      function appendRequestLinkDetailPair(grid, label, value, options) {
        const pair = document.createElement('div');
        pair.className = 'request-link-detail-pair';
        if (options?.span) {
          pair.dataset.span = String(options.span);
        }
        const term = document.createElement('dt');
        term.textContent = label;
        const description = document.createElement('dd');
        if (options?.kind === 'http') {
          description.dataset.display = 'badges';
          description.appendChild(createRequestLinkHttpBadges(value));
        } else if (options?.badge) {
          description.dataset.display = 'badges';
          description.appendChild(createRequestLinkBadge(value, options?.tone));
        } else {
          description.textContent = value === null || value === undefined || value === ''
            ? '-'
            : String(value);
        }
        if (options?.mono) {
          description.dataset.mono = 'true';
        }
        pair.append(term, description);
        grid.appendChild(pair);
      }

      function createRequestLinkDetailSection(title, fields) {
        const section = document.createElement('section');
        section.className = 'request-link-detail-section';
        const heading = document.createElement('h4');
        heading.textContent = title;
        const grid = document.createElement('dl');
        grid.className = 'request-link-detail-grid';
        for (const field of fields) {
          appendRequestLinkDetailPair(grid, field.label, field.value, field);
        }
        section.append(heading, grid);
        return section;
      }

      function formatTruncatedRequestLinkJsonText(rawText) {
        const maxDepth = 64;
        const maxOutputLength = rawText.length * 4 + 1024;
        let output = '';
        let depth = 0;
        let inString = false;
        let escaped = false;
        const append = (value) => {
          if (output.length + value.length > maxOutputLength) {
            return false;
          }
          output += value;
          return true;
        };
        const appendLine = () => append('\\n' + '  '.repeat(depth));
        for (let index = 0; index < rawText.length; index += 1) {
          const character = rawText[index];
          if (inString) {
            if (!append(character)) {
              return rawText;
            }
            if (escaped) {
              escaped = false;
            } else if (character === '\\\\') {
              escaped = true;
            } else if (character === '"') {
              inString = false;
            }
            continue;
          }
          if (/\\s/.test(character)) {
            continue;
          }
          if (character === '"') {
            inString = true;
            if (!append(character)) {
              return rawText;
            }
            continue;
          }
          if (character === '{' || character === '[') {
            if (!append(character)) {
              return rawText;
            }
            depth += 1;
            if (depth > maxDepth || !appendLine()) {
              return rawText;
            }
            continue;
          }
          if (character === '}' || character === ']') {
            if (depth <= 0) {
              return rawText;
            }
            depth -= 1;
            output = output.replace(/\\n[ ]*$/, '');
            if (!appendLine() || !append(character)) {
              return rawText;
            }
            continue;
          }
          if (character === ',') {
            if (!append(character) || !appendLine()) {
              return rawText;
            }
            continue;
          }
          if (character === ':') {
            if (!append(': ')) {
              return rawText;
            }
            continue;
          }
          if (!append(character)) {
            return rawText;
          }
        }
        return output;
      }

      // 只格式化详情页的展示文本，不改写管理 API 返回的原始正文。
      function formatRequestLinkContentText(content) {
        const rawText = typeof content?.text === 'string' ? content.text : '';
        if (!rawText || content?.binary) {
          return rawText;
        }
        const contentType = String(content?.content_type || '').toLowerCase();
        const parseJson = (value) => {
          try {
            return { ok: true, value: JSON.parse(value) };
          } catch {
            return { ok: false, value: null };
          }
        };
        if (contentType.includes('event-stream') || /^(?:event:|data:)/m.test(rawText)) {
          const formatEventLines = (eventLines) => {
            const dataLines = [];
            for (let index = 0; index < eventLines.length; index += 1) {
              const match = eventLines[index].match(/^(\\s*)data:(?: ?)(.*)$/);
              if (match) {
                dataLines.push({ index, indent: match[1], value: match[2] });
              }
            }
            if (dataLines.length === 0) {
              return eventLines;
            }
            const firstIndex = dataLines[0].index;
            const lastIndex = dataLines[dataLines.length - 1].index;
            if (lastIndex - firstIndex + 1 !== dataLines.length) {
              return eventLines;
            }
            const payload = dataLines.map((line) => line.value).join('\\n');
            const normalizedPayload = payload.trim();
            if (!normalizedPayload || normalizedPayload === '[DONE]') {
              return eventLines;
            }
            const parsed = parseJson(payload);
            const truncatedFormatted =
              !parsed.ok &&
              content?.truncated === true &&
              /^[\\s]*[\\[{]/.test(payload)
                ? formatTruncatedRequestLinkJsonText(payload)
                : null;
            if (!parsed.ok && (!truncatedFormatted || truncatedFormatted === payload)) {
              return eventLines;
            }
            const prefix = dataLines[0].indent + 'data: ';
            const formattedPayload = parsed.ok
              ? JSON.stringify(parsed.value, null, 2)
              : truncatedFormatted;
            const formattedDataLines = formattedPayload
              .split('\\n')
              .map((part) => prefix + part);
            return [
              ...eventLines.slice(0, firstIndex),
              ...formattedDataLines,
              ...eventLines.slice(lastIndex + 1),
            ];
          };
          const formattedLines = [];
          let eventLines = [];
          for (const line of rawText.split(/\\r?\\n/)) {
            if (line.length === 0) {
              formattedLines.push(...formatEventLines(eventLines), line);
              eventLines = [];
              continue;
            }
            eventLines.push(line);
          }
          formattedLines.push(...formatEventLines(eventLines));
          return formattedLines.join('\\n');
        }
        const mayBeJson = contentType.includes('json') || /^[\\s]*[\\[{]/.test(rawText);
        if (!mayBeJson) {
          return rawText;
        }
        const parsed = parseJson(rawText);
        if (parsed.ok) {
          return JSON.stringify(parsed.value, null, 2);
        }
        return content?.truncated === true && /^[\\s]*[\\[{]/.test(rawText)
          ? formatTruncatedRequestLinkJsonText(rawText)
          : rawText;
      }

      function createRequestLinkContentSection(title, content, emptyText, scrollKey) {
        const section = document.createElement('section');
        section.className = 'request-link-detail-section';
        const heading = document.createElement('h4');
        heading.textContent = title;
        section.appendChild(heading);
        if (!content || typeof content !== 'object') {
          const empty = document.createElement('p');
          empty.className = 'request-link-content-empty';
          empty.textContent = emptyText;
          section.appendChild(empty);
          return section;
        }

        const meta = document.createElement('div');
        meta.className = 'request-link-content-meta';
        const hasByteLengths =
          Number.isInteger(content.byte_length) &&
          Number.isInteger(content.captured_bytes);
        const metaParts = [
          content.content_type || '内容类型未知',
          hasByteLengths && content.truncated
            ? '已保留 ' +
              String(content.captured_bytes) +
              ' / 原始 ' +
              String(content.byte_length) +
              ' 字节'
            : Number.isInteger(content.byte_length)
              ? String(content.byte_length) + ' 字节'
              : '大小未知',
          content.complete ? '传输已结束' : '传输尚未结束',
          '未脱敏内容',
        ];
        if (content.truncated) {
          metaParts.push('内容已截断');
        }
        if (content.binary) {
          metaParts.push('二进制内容');
        }
        for (const value of metaParts) {
          const item = document.createElement('span');
          item.textContent = value;
          meta.appendChild(item);
        }

        const viewer = document.createElement('pre');
        viewer.className = 'request-link-content-viewer';
        viewer.dataset.requestLinkScrollKey = scrollKey;
        const formattedText = formatRequestLinkContentText(content);
        viewer.textContent = formattedText.length > 0
          ? formattedText
          : '（空内容）';
        section.append(meta, viewer);
        return section;
      }

      function captureRequestLinkDetailScrollState(container) {
        const state = {
          scrollTop: Number.isFinite(container?.scrollTop) ? container.scrollTop : 0,
          scrollLeft: Number.isFinite(container?.scrollLeft) ? container.scrollLeft : 0,
          children: {},
        };
        const scrollNodes = container?.querySelectorAll?.('[data-request-link-scroll-key]') || [];
        for (const node of scrollNodes) {
          const key = node?.dataset?.requestLinkScrollKey;
          if (!key) {
            continue;
          }
          state.children[key] = {
            scrollTop: Number.isFinite(node.scrollTop) ? node.scrollTop : 0,
            scrollLeft: Number.isFinite(node.scrollLeft) ? node.scrollLeft : 0,
          };
        }
        return state;
      }

      function restoreRequestLinkDetailScrollState(container, state) {
        if (!container || !state) {
          return;
        }
        container.scrollTop = Number.isFinite(state.scrollTop) ? state.scrollTop : 0;
        container.scrollLeft = Number.isFinite(state.scrollLeft) ? state.scrollLeft : 0;
        const scrollNodes = container.querySelectorAll?.('[data-request-link-scroll-key]') || [];
        for (const node of scrollNodes) {
          const key = node?.dataset?.requestLinkScrollKey;
          const childState = key ? state.children?.[key] : null;
          if (!childState) {
            continue;
          }
          node.scrollTop = Number.isFinite(childState.scrollTop) ? childState.scrollTop : 0;
          node.scrollLeft = Number.isFinite(childState.scrollLeft) ? childState.scrollLeft : 0;
        }
      }

      function buildRequestLinkAttemptTable(entry) {
        const section = document.createElement('section');
        section.className = 'request-link-detail-section';
        const heading = document.createElement('h4');
        const attemptCount = Array.isArray(entry?.attempts) ? entry.attempts.length : 0;
        const truncatedCount = Number.isInteger(entry?.attempts_truncated_count)
          ? entry.attempts_truncated_count
          : 0;
        heading.textContent = '尝试明细 (' + String(attemptCount) + ')' +
          (truncatedCount > 0 ? '，另有 ' + String(truncatedCount) + ' 条已省略' : '');
        section.appendChild(heading);
        if (attemptCount === 0) {
          const empty = document.createElement('p');
          empty.className = 'request-link-detail-loading';
          empty.textContent = '该请求尚未派发到上游。';
          section.appendChild(empty);
          return section;
        }

        const wrap = document.createElement('div');
        wrap.className = 'request-link-attempt-wrap';
        wrap.dataset.requestLinkScrollKey = 'attempts';
        const table = document.createElement('table');
        table.className = 'request-link-attempt-table';
        const head = document.createElement('thead');
        const headRow = document.createElement('tr');
        for (const label of [
          '序号',
          '状态',
          '上游开始时间',
          '状态码',
          '拦截结果',
          'Token 明细',
          '输出速率',
          '最终动作',
          '耗时',
          '错误代码',
        ]) {
          const cell = document.createElement('th');
          cell.scope = 'col';
          cell.textContent = label;
          headRow.appendChild(cell);
        }
        head.appendChild(headRow);
        const body = document.createElement('tbody');
        for (const attempt of entry.attempts) {
          const row = document.createElement('tr');
          const blockedByGateway = attempt?.blocked_by_gateway;
          const interceptLabel = blockedByGateway === true
            ? '已拦截'
            : blockedByGateway === false
              ? '未拦截'
              : '待判定';
          const errorValue = attempt?.failure_summary?.code ||
            attempt?.failure_summary?.message ||
            '-';
          const values = [
            { value: Number.isInteger(attempt?.attempt_number) ? String(attempt.attempt_number) : '-' },
            {
              kind: 'badge',
              value: attempt?.status === 'running' ? '运行中' : '已完成',
              tone: attempt?.status === 'running' ? 'info' : 'success',
            },
            { value: formatTimestamp(attempt?.upstream_fetch_started_at) },
            { kind: 'http', value: attempt },
            {
              kind: 'badge',
              value: interceptLabel,
              tone: blockedByGateway === true
                ? 'danger'
                : blockedByGateway === false
                  ? 'success'
                  : 'warning',
            },
            { kind: 'tokens', value: attempt },
            {
              kind: 'badge',
              value: formatRequestLinkTpsChinese(attempt?.output_tps),
              tone: Number.isFinite(attempt?.output_tps) ? 'info' : 'neutral',
            },
            {
              kind: 'badge',
              value: getRequestLinkFinalActionLabel(attempt?.final_action),
              tone: getRequestLinkFinalActionTone(attempt?.final_action),
            },
            { kind: 'badge', value: formatRequestLinkDurationChinese(attempt), tone: 'neutral' },
            {
              kind: 'badge',
              value: errorValue,
              tone: errorValue === '-' ? 'neutral' : 'danger',
            },
          ];
          for (const descriptor of values) {
            const cell = document.createElement('td');
            if (descriptor.kind === 'http') {
              cell.appendChild(createRequestLinkHttpBadges(descriptor.value));
            } else if (descriptor.kind === 'tokens') {
              const tokenBadges = createRequestLinkTokenBadges(descriptor.value);
              if (tokenBadges.children.length === 0) {
                cell.setAttribute('aria-hidden', 'true');
              } else {
                cell.appendChild(tokenBadges);
              }
            } else if (descriptor.kind === 'badge') {
              cell.appendChild(createRequestLinkBadge(descriptor.value, descriptor.tone));
            } else {
              cell.textContent = descriptor.value;
            }
            row.appendChild(cell);
          }
          body.appendChild(row);
        }
        table.append(head, body);
        wrap.appendChild(table);
        section.appendChild(wrap);
        return section;
      }

      function renderRequestLinkDetail(entry) {
        if (!refs.requestLinkDetailBody) {
          return;
        }
        const scrollState = captureRequestLinkDetailScrollState(refs.requestLinkDetailBody);
        refs.requestLinkDetailTitle.textContent = '请求序号 ' + String(entry?.seq ?? '-');
        const requestPhase = entry?.phase || entry?.status;
        refs.requestLinkDetailMeta.textContent =
          getRequestLinkStatusLabel(requestPhase) + ' · ' +
          String(entry?.method || '-') + ' · ' +
          formatTimestamp(entry?.started_at || entry?.at);
        refs.requestLinkDetailBody.textContent = '';
        refs.requestLinkDetailBody.append(
          createRequestLinkDetailSection('请求信息', [
            { label: '网关请求编号', value: entry?.gateway_request_id, span: 2, mono: true },
            { label: 'Codex Session ID', value: entry?.session_id, span: 2, mono: true },
            { label: 'Codex Turn ID', value: entry?.turn_id, span: 2, mono: true },
            {
              label: '请求状态',
              value: getRequestLinkStatusLabel(requestPhase),
              badge: true,
              tone: getRequestLinkStatusTone(requestPhase),
            },
            {
              label: '请求类型',
              value: getRequestLinkRequestKindLabel(entry?.request_kind),
              badge: true,
              tone: 'neutral',
            },
            { label: '请求方法', value: entry?.method, mono: true, badge: true, tone: 'info' },
            { label: '请求模型', value: entry?.model || '-' },
            { label: '上游模型', value: entry?.upstream_model || '-' },
            {
              label: '推理强度',
              value: getRequestLinkReasoningEffortLabel(entry?.reasoning_effort),
              badge: true,
              tone: 'warning',
            },
            {
              label: '流式请求',
              value: entry?.is_streaming === null ? '-' : entry.is_streaming ? '是' : '否',
              badge: true,
              tone: entry?.is_streaming ? 'info' : 'neutral',
            },
            {
              label: '启用检查',
              value: entry?.inspection_enabled === null ? '-' : entry.inspection_enabled ? '是' : '否',
              badge: true,
              tone: entry?.inspection_enabled ? 'success' : 'warning',
            },
            {
              label: '请求体大小（字节）',
              value: Number.isInteger(entry?.body_bytes) ? String(entry.body_bytes) : '-',
              badge: true,
              tone: 'neutral',
            },
            { label: '脱敏请求地址', value: entry?.url, span: 4, mono: true },
          ]),
          createRequestLinkContentSection(
            '请求内容',
            entry?.request_content,
            '请求正文尚未读取、已被拒绝或不可用。',
            'request',
          ),
          createRequestLinkDetailSection('生命周期与结果', [
            { label: '开始时间', value: formatTimestamp(entry?.started_at) },
            { label: '最后更新', value: formatTimestamp(entry?.updated_at) },
            { label: '完成时间', value: formatTimestamp(entry?.completed_at) },
            { label: '总耗时', value: formatRequestLinkDurationChinese(entry), badge: true, tone: 'neutral' },
            ...(entry?.queued_at ? [
              { label: '进入队列时间', value: formatTimestamp(entry.queued_at) },
              {
                label: '当前排队位置',
                value: Number.isInteger(entry?.queue_position) && entry.queue_position > 0
                  ? '第 ' + String(entry.queue_position) + ' 位'
                  : '-',
                badge: true,
                tone: 'warning',
              },
              { label: '获准执行时间', value: formatTimestamp(entry.execution_granted_at) },
              {
                label: '累计排队等待',
                value: formatRequestLinkQueueWait(
                  entry.queue_wait_duration_ms ?? entry.queue_wait_ms,
                ),
                badge: true,
                tone: 'warning',
              },
            ] : []),
            { label: '上游尝试次数', value: entry?.attempt_count ?? 0, badge: true, tone: 'info' },
            { label: '内部重试次数', value: entry?.retry_count ?? 0, badge: true, tone: entry?.retry_count > 0 ? 'warning' : 'neutral' },
            { label: '客户端 / 上游状态码', value: entry, kind: 'http' },
            {
              label: '最终动作',
              value: getRequestLinkFinalActionLabel(entry?.final_action),
              badge: true,
              tone: getRequestLinkFinalActionTone(entry?.final_action),
            },
            {
              label: '拦截结果',
              value: getRequestLinkInterceptLabel(entry?.intercept_status),
              badge: true,
              tone: getRequestLinkInterceptTone(entry?.intercept_status),
            },
            {
              label: '曾命中规则',
              value: entry?.matched_current_rule ? '是' : '否',
              badge: true,
              tone: entry?.matched_current_rule ? 'warning' : 'neutral',
            },
            {
              label: '最终尝试被拦截',
              value: entry?.final_intercepted === null ? '-' : entry.final_intercepted ? '是' : '否',
              badge: true,
              tone: entry?.final_intercepted === true
                ? 'danger'
                : entry?.final_intercepted === false
                  ? 'success'
                  : 'neutral',
            },
            {
              label: '拦截豁免原因',
              value: getRequestLinkExemptReasonLabel(entry?.intercept_exempt_reason),
              badge: true,
              tone: entry?.intercept_exempt_reason ? 'warning' : 'neutral',
            },
          ]),
          createRequestLinkDetailSection('Token 与输出速率', [
            { label: '输入 Token（不含缓存）', value: formatRequestLinkTokenValue(getRequestLinkDisplayedInputTokens(entry?.token_details)), badge: true, tone: 'info' },
            { label: '缓存输入 Token', value: formatRequestLinkTokenValue(entry?.token_details?.cached_input_tokens), badge: true, tone: 'success' },
            { label: '缓存创建 Token', value: formatRequestLinkTokenValue(entry?.token_details?.cache_creation_input_tokens), badge: true, tone: 'warning' },
            { label: '推理 Token（上游 usage）', value: formatRequestLinkTokenValue(entry?.token_details?.reasoning_tokens), badge: true, tone: 'info' },
            { label: '输出 Token', value: formatRequestLinkTokenValue(entry?.token_details?.output_tokens), badge: true, tone: 'success' },
            { label: '总 Token', value: formatRequestLinkTokenValue(entry?.token_details?.total_tokens), badge: true, tone: 'neutral' },
            { label: '每秒输出 Token 数', value: formatRequestLinkTpsChinese(entry?.output_tps), badge: true, tone: Number.isFinite(entry?.output_tps) ? 'info' : 'neutral' },
            { label: '每秒可见输出 Token 数', value: formatRequestLinkTpsChinese(entry?.visible_output_tps), badge: true, tone: Number.isFinite(entry?.visible_output_tps) ? 'info' : 'neutral' },
            { label: '推理折算后每秒 Token 数', value: formatRequestLinkTpsChinese(entry?.reasoning_adjusted_tps), badge: true, tone: Number.isFinite(entry?.reasoning_adjusted_tps) ? 'info' : 'neutral' },
            { label: '累计范围', value: '所有已完成的上游尝试', badge: true, tone: 'neutral' },
          ]),
        );
        if (entry?.failure_summary) {
          refs.requestLinkDetailBody.appendChild(
            createRequestLinkDetailSection('失败信息', [
              { label: '错误类型', value: entry.failure_summary.type || '-', span: 2, badge: true, tone: 'danger' },
              { label: '错误代码', value: entry.failure_summary.code || '-', span: 2, mono: true, badge: true, tone: 'danger' },
            ]),
          );
        }
        refs.requestLinkDetailBody.appendChild(
          createRequestLinkContentSection(
            '返回内容',
            entry?.response_content,
            entry?.status === 'queued' || entry?.status === 'preparing' || entry?.status === 'running'
              ? '返回内容尚未产生。'
              : '该请求没有可展示的返回正文。',
            'response',
          ),
        );
        refs.requestLinkDetailBody.appendChild(buildRequestLinkAttemptTable(entry));
        restoreRequestLinkDetailScrollState(refs.requestLinkDetailBody, scrollState);
      }

      async function loadRequestLinkDetail(seq, options) {
        if (!refs.requestLinkDetailBody || !Number.isSafeInteger(seq)) {
          return;
        }
        const loadSequence = requestLinkDetailLoadSequence + 1;
        requestLinkDetailLoadSequence = loadSequence;
        if (options?.showLoading) {
          refs.requestLinkDetailTitle.textContent = '请求序号 ' + String(seq);
          refs.requestLinkDetailMeta.textContent = '正在读取...';
          refs.requestLinkDetailBody.textContent = '';
          const loading = document.createElement('p');
          loading.className = 'request-link-detail-loading';
          loading.textContent = '正在读取请求详情...';
          refs.requestLinkDetailBody.appendChild(loading);
        }
        try {
          const detailUrl = new URL(
            ui.requestLinksPath + '/' + encodeURIComponent(String(seq)),
            window.location.origin,
          );
          const response = await fetchWithTimeout(detailUrl.toString(), { cache: 'no-store' });
          const payload = await response.json();
          if (!response.ok || payload?.ok !== true) {
            throw new Error(payload?.error?.message || '读取请求详情失败');
          }
          if (loadSequence !== requestLinkDetailLoadSequence || openRequestLinkDetailSeq !== seq) {
            return;
          }
          renderRequestLinkDetail(payload.entry);
        } catch (error) {
          if (loadSequence !== requestLinkDetailLoadSequence || openRequestLinkDetailSeq !== seq) {
            return;
          }
          refs.requestLinkDetailMeta.textContent = '读取失败';
          refs.requestLinkDetailBody.textContent = '';
          const errorMessage = document.createElement('p');
          errorMessage.className = 'request-link-detail-error';
          errorMessage.textContent = error?.message || String(error);
          refs.requestLinkDetailBody.appendChild(errorMessage);
        }
      }

      function openRequestLinkDetail(seq) {
        if (!refs.requestLinkDetailDialog || !Number.isSafeInteger(seq)) {
          return;
        }
        openRequestLinkDetailSeq = seq;
        if (!refs.requestLinkDetailDialog.open) {
          if (typeof refs.requestLinkDetailDialog.showModal === 'function') {
            refs.requestLinkDetailDialog.showModal();
          } else {
            refs.requestLinkDetailDialog.setAttribute('open', '');
          }
        }
        void loadRequestLinkDetail(seq, { showLoading: true });
      }

      async function loadRequestLinks() {
        if (!refs.requestLinksMeta || !refs.requestLinksTables) {
          return;
        }
        const url = new URL(ui.requestLinksPath, window.location.origin);
        url.searchParams.set('queue_offset', String(requestLinksQueueOffset));
        url.searchParams.set('queue_limit', String(requestLinksQueuePageSize));
        try {
          const response = await fetchWithTimeout(url.toString(), { cache: 'no-store' });
          const payload = await response.json();
          if (!response.ok || payload?.ok !== true) {
            throw new Error(payload?.error?.message || '读取请求链接失败');
          }
          renderRequestLinks(payload);
          if (
            Number.isSafeInteger(openRequestLinkDetailSeq) &&
            refs.requestLinkDetailDialog?.open
          ) {
            void loadRequestLinkDetail(openRequestLinkDetailSeq, { showLoading: false });
          }
        } catch (error) {
          refs.requestLinksMeta.setAttribute('data-tone', 'error');
          refs.requestLinksMeta.textContent =
            '读取请求链接失败：' + (error?.message || String(error));
        }
      }

      async function loadInterceptErrors() {
        if (!refs.interceptErrorsMeta || !refs.interceptErrorsList) {
          return;
        }
        const url = new URL(ui.interceptErrorsPath, window.location.origin);
        url.searchParams.set('group_limit', '100');
        url.searchParams.set('per_group_limit', '50');
        try {
          const response = await fetchWithTimeout(url.toString(), { cache: 'no-store' });
          let payload = null;
          try {
            payload = await response.json();
          } catch {
            throw new Error(
              response.ok
                ? '拦截报错响应不是有效 JSON'
                : '读取拦截报错失败（HTTP ' + String(response.status) + '）',
            );
          }
          if (!response.ok || payload?.ok !== true) {
            throw new Error(
              payload?.error?.message ||
              '读取拦截报错失败（HTTP ' + String(response.status) + '）',
            );
          }
          renderInterceptErrors(payload);
        } catch (error) {
          refs.interceptErrorsMeta.setAttribute('data-tone', 'error');
          refs.interceptErrorsMeta.textContent =
            '读取拦截报错失败：' + (error?.message || String(error));
          refs.interceptErrorsList.textContent = '';
          const errorMessage = document.createElement('p');
          errorMessage.className = 'intercept-errors-empty';
          errorMessage.textContent = '暂时无法读取拦截报错。';
          refs.interceptErrorsList.appendChild(errorMessage);
        }
      }

      function renderLogs(payload, replaceAll) {
        const entries = Array.isArray(payload?.entries) ? payload.entries : [];
        const rendered = entries
          .map((entry) => {
            const at = entry?.at ? formatTimestamp(entry.at) : '-';
            const message = entry?.message ? entry.message : '';
            return at + ' ' + message;
          })
          .join('\\n');

        if (replaceAll) {
          refs.logsOutput.textContent = rendered || '当前还没有日志。';
        } else if (rendered) {
          const current = refs.logsOutput.textContent.trim();
          refs.logsOutput.textContent = current ? current + '\\n' + rendered : rendered;
        }

        if (!rendered && replaceAll) {
          refs.logsOutput.textContent = '当前还没有日志。';
        }

        refs.logsMeta.textContent =
          '已载入 ' +
          String(payload?.total_entries ?? entries.length) +
          ' 条日志，最新序号 ' +
          String(payload?.latest_seq ?? lastLogSeq) +
          '。';
        refs.logsOutput.scrollTop = refs.logsOutput.scrollHeight;
        if (Number.isInteger(payload?.latest_seq)) {
          lastLogSeq = payload.latest_seq;
        }
      }

      async function loadLogs(incremental) {
        const shouldReplaceAll = !incremental || lastLogSeq === 0 || logsNeedFullReload;
        const url = new URL(ui.logsPath, window.location.origin);
        const requestedSinceSeq = shouldReplaceAll ? null : lastLogSeq;
        if (requestedSinceSeq !== null) {
          url.searchParams.set('since_seq', String(lastLogSeq));
        }
        const response = await fetchWithTimeout(url.toString(), { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '读取日志失败');
        }
        if (
          requestedSinceSeq !== null &&
          Number.isInteger(payload?.latest_seq) &&
          payload.latest_seq < requestedSinceSeq
        ) {
          lastLogSeq = 0;
          logsNeedFullReload = false;
          await loadLogs(false);
          return;
        }
        renderLogs(payload, shouldReplaceAll);
        logsNeedFullReload = false;
      }

      async function loadStatus(options) {
        const refreshForm = Boolean(options?.refreshForm);
        const response = await fetchWithTimeout(ui.statusPath, { cache: 'no-store' });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload?.error?.message || '读取状态失败');
        }
        const nextStartedAt = payload.metrics?.started_at || null;
        if (lastGatewayStartedAt && nextStartedAt && nextStartedAt !== lastGatewayStartedAt) {
          if (!reloadingForGatewayRestart && typeof window.location?.reload === 'function') {
            reloadingForGatewayRestart = true;
            window.location.reload();
            return;
          }
        }
        lastGatewayStartedAt = nextStartedAt;
        fillStatus(payload, {
          preferFormEnabled: hasLoadedForm && !refreshForm,
        });
        if (refreshForm || !hasLoadedForm) {
          fillForm(payload.config || {}, { forceProviderPool: true });
          hasLoadedForm = true;
        }
      }

      async function saveConfig(event) {
        event.preventDefault();
        refs.saveButton.disabled = true;
        refs.maxConcurrentRequestsEnabledInput.disabled = true;
        refs.maxConcurrentRequestsInput.disabled = true;
        setMessage('正在保存配置...', '');

        try {
          const interceptPayload = collectInterceptPayloadFromForm();
          const response = await fetch(ui.configPath, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              reasoning_equals: parseReasoningInput(),
              reasoning_match_mode: refs.reasoningMatchModeSelect.value,
              endpoints: parseEndpointsInput(),
              max_concurrent_requests_enabled: refs.maxConcurrentRequestsEnabledInput.checked,
              max_concurrent_requests: Number.parseInt(refs.maxConcurrentRequestsInput.value, 10),
              ...interceptPayload,
              non_stream_status_code: Number.parseInt(refs.statusCodeInput.value, 10),
              guard_retry_attempts: Number.parseInt(refs.guardRetryAttemptsInput.value, 10),
              capacity_retry: {
                enabled: refs.capacityRetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.capacityRetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.capacityRetryIntervalMsInput.value, 10),
              },
              http_429_retry: {
                enabled: refs.http429RetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.http429RetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.http429RetryIntervalMsInput.value, 10),
              },
              upstream_unavailable_retry: {
                enabled: refs.upstreamUnavailableRetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.upstreamUnavailableRetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.upstreamUnavailableRetryIntervalMsInput.value, 10),
              },
              http_4xx_retry: {
                enabled: refs.http4xxRetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.http4xxRetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.http4xxRetryIntervalMsInput.value, 10),
              },
              http_5xx_retry: {
                enabled: refs.http5xxRetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.http5xxRetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.http5xxRetryIntervalMsInput.value, 10),
              },
              error_message_retry: {
                enabled: refs.errorMessageRetryEnabledInput.checked,
                max_retries: Number.parseInt(refs.errorMessageRetryMaxRetriesInput.value, 10),
                interval_ms: Number.parseInt(refs.errorMessageRetryIntervalMsInput.value, 10),
              },
              latency_guard: {
                enabled: refs.latencyGuardEnabledInput.checked,
                first_progress_timeout_ms: Number.parseInt(refs.firstProgressTimeoutMsInput.value, 10),
                first_progress_action: refs.firstProgressActionSelect.value,
                total_timeout_ms: Number.parseInt(refs.totalTimeoutMsInput.value, 10),
              },
              log_match: refs.logMatchInput.checked,
              observability: collectObservabilityPayloadFromForm(),
              active_probe: collectActiveProbeFormPayload(),
            }),
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '保存失败');
          }
          fillStatus(payload);
          fillForm(payload.config || {}, { forceProviderPool: false });
          hasLoadedForm = true;
          await loadLogs(false);
          setMessage('配置已保存，并已对当前 gateway 立即生效。', 'success');
        } catch (error) {
          setMessage(error?.message || String(error), 'error');
        } finally {
          refs.saveButton.disabled = false;
          refs.maxConcurrentRequestsEnabledInput.disabled = false;
          refs.maxConcurrentRequestsInput.disabled = false;
          syncConcurrencyLimitControlsFromForm();
        }
      }

      async function runProbeNow() {
        refs.probeRunButton.disabled = true;
        setMessage('正在触发主动探针...', '');
        try {
          const response = await fetch('${PROBE_RUN_API_PATH}', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              active_probe: collectActiveProbeFormPayload(),
            }),
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '触发主动探针失败');
          }
          await loadStatus({ refreshForm: false });
          await loadLogs(false);
          setMessage('主动探针已触发。', 'success');
        } catch (error) {
          setMessage(error?.message || String(error), 'error');
        } finally {
          refs.probeRunButton.disabled = false;
        }
      }

      async function restoreConfig() {
        if (!window.confirm('恢复后会关闭当前 gateway，并把 Codex 配置切回原上游。确定继续吗？')) {
          return;
        }

        refs.restoreButton.disabled = true;
        stoppedByRestore = true;
        stopPolling();
        setMessage('正在触发恢复，页面很快会失联...', '');

        try {
          const response = await fetch(ui.restorePath, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({}),
          });
          const payload = await response.json();
          if (!response.ok) {
            throw new Error(payload?.error?.message || '恢复失败');
          }
          setMessage('恢复脚本已启动，等待 gateway 关闭。', 'success');
        } catch (error) {
          setMessage(error?.message || String(error), 'error');
          refs.restoreButton.disabled = false;
          return;
        }

        window.setTimeout(async () => {
          try {
            await fetch(ui.statusPath, { cache: 'no-store' });
          } catch {
            setMessage('gateway 已关闭，Codex 原设置应已恢复。', 'success');
          }
        }, 1200);
      }

      function stopPolling() {
        if (pollTimer) {
          window.clearTimeout(pollTimer);
          pollTimer = null;
        }
        if (historicalRefreshTimer) {
          window.clearTimeout(historicalRefreshTimer);
          historicalRefreshTimer = null;
        }
      }

      function scheduleHistoricalRefresh(delayMs = 30000) {
        if (stoppedByRestore || document.hidden || historicalRefreshTimer) {
          return;
        }
        historicalRefreshTimer = window.setTimeout(async () => {
          historicalRefreshTimer = null;
          if (stoppedByRestore || document.hidden || historicalRefreshInFlight) {
            scheduleHistoricalRefresh(delayMs);
            return;
          }
          historicalRefreshInFlight = true;
          try {
            await Promise.allSettled([loadReasoningBehavior(), loadLatestHistoricalImport()]);
          } finally {
            historicalRefreshInFlight = false;
            scheduleHistoricalRefresh(delayMs);
          }
        }, delayMs);
      }

      function scheduleLivePoll(delayMs = 2000) {
        if (stoppedByRestore || document.hidden || pollTimer) {
          return;
        }
        pollTimer = window.setTimeout(async () => {
          pollTimer = null;
          if (stoppedByRestore || document.hidden || livePollInFlight) {
            scheduleLivePoll(delayMs);
            return;
          }
          livePollInFlight = true;
          try {
            const results = await Promise.allSettled([
              loadStatus({ refreshForm: false }),
              loadRequestLinks(),
              loadInterceptErrors(),
              loadLogs(true),
            ]);
            const failed = results.find((result) => result.status === 'rejected');
            if (failed && !stoppedByRestore) {
              setMessage(failed.reason?.message || String(failed.reason), 'error');
            }
          } finally {
            livePollInFlight = false;
            scheduleLivePoll(delayMs);
          }
        }, delayMs);
      }

      async function refreshLiveData() {
        if (stoppedByRestore) {
          return;
        }
        const results = await Promise.allSettled([
          loadStatus({ refreshForm: false }),
          loadRequestLinks(),
          loadInterceptErrors(),
          loadLogs(true),
        ]);
        const failed = results.find((result) => result.status === 'rejected');
        if (failed && !stoppedByRestore) {
          setMessage(failed.reason?.message || String(failed.reason), 'error');
        }
      }

      refs.form.addEventListener('submit', saveConfig);
      refs.providerPoolAddProviderButton.addEventListener('click', addProviderPoolProvider);
      refs.providerPoolSaveButton.addEventListener('click', saveProviderPool);
      refs.providerPoolRefreshButton.addEventListener('click', async () => {
        refs.providerPoolRefreshButton.disabled = true;
        setProviderPoolMessage('正在刷新服务端配置...', '');
        try {
          await loadStatus({ refreshForm: true });
          setProviderPoolMessage('已载入最新服务端配置。', 'success');
        } catch (error) {
          setProviderPoolMessage(error?.message || String(error), 'error');
        } finally {
          refs.providerPoolRefreshButton.disabled = false;
        }
      });
      refs.providerPoolProviders.addEventListener('input', handleProviderPoolEditorInput);
      refs.providerPoolProviders.addEventListener('change', handleProviderPoolEditorInput);
      refs.providerPoolProviders.addEventListener('click', handleProviderPoolEditorAction);
      refs.providerPoolHealthList.addEventListener('click', (event) => {
        const trigger = event.target?.closest?.('[data-health-release]');
        if (trigger && refs.providerPoolHealthList.contains(trigger)) {
          void releaseProviderPoolHealth(trigger);
        }
      });
      [
        refs.providerPoolEnabledInput,
        refs.providerPoolSelectionModeSelect,
        refs.providerPoolFetchEnabledInput,
        refs.providerPoolFetchLimitInput,
        refs.providerPoolMaxQueuedRequestsInput,
        refs.providerPoolMaxSwitchesRoundInput,
        refs.providerPoolMaxSwitchesRequestInput,
        refs.providerPoolModelRoutingEnabledInput,
        refs.providerPoolCooldownEnabledInput,
        refs.providerPoolCircuitBreakerEnabledInput,
        refs.providerPoolAffinityEnabledInput,
        refs.providerPoolAffinityMaxEntriesInput,
      ].forEach((control) => {
        control.addEventListener('input', syncProviderPoolRootDraft);
        control.addEventListener('change', syncProviderPoolRootDraft);
      });
      applyTheme(getStoredTheme());
      if (refs.requestLinksTables) {
        refs.requestLinksTables.addEventListener('click', (event) => {
          const queuePageTrigger = event.target?.closest?.('[data-request-links-queue-page]');
          if (queuePageTrigger && refs.requestLinksTables.contains(queuePageTrigger)) {
            const direction = queuePageTrigger.getAttribute('data-request-links-queue-page');
            if (direction === 'previous') {
              requestLinksQueueOffset = Math.max(0, requestLinksQueueOffset - requestLinksQueueLimit);
            } else if (direction === 'next') {
              requestLinksQueueOffset += requestLinksQueueLimit;
            } else {
              return;
            }
            void loadRequestLinks();
            return;
          }
          const trigger = event.target?.closest?.('[data-request-link-seq]');
          if (!trigger || !refs.requestLinksTables.contains(trigger)) {
            return;
          }
          const seq = Number(trigger.getAttribute('data-request-link-seq'));
          if (Number.isSafeInteger(seq) && seq > 0) {
            openRequestLinkDetail(seq);
          }
        });
      }
      if (refs.interceptErrorsList) {
        refs.interceptErrorsList.addEventListener('click', (event) => {
          const trigger = event.target?.closest?.('[data-intercept-error-content]');
          if (!trigger || !refs.interceptErrorsList.contains(trigger)) {
            return;
          }
          const row = trigger.closest('tr');
          if (!row || !refs.interceptErrorsList.contains(row)) {
            return;
          }
          const rawRecordIndex = row.getAttribute('data-intercept-error-record-index');
          const groupKey = row?.getAttribute('data-intercept-error-group-key');
          if (!groupKey || !/^\\d+$/.test(rawRecordIndex || '')) {
            return;
          }
          const recordIndex = Number(rawRecordIndex);
          if (!Number.isSafeInteger(recordIndex) || recordIndex < 0) {
            return;
          }
          const group = latestInterceptErrorGroups.get(groupKey);
          const record = Array.isArray(group?.records) ? group.records[recordIndex] : null;
          if (record?.upstream_error_content) {
            openInterceptErrorContent(record);
          }
        });
        refs.interceptErrorsList.addEventListener('toggle', (event) => {
          const details = event.target;
          if (
            !details ||
            details.tagName !== 'DETAILS' ||
            !details.classList.contains('intercept-error-group')
          ) {
            return;
          }
          const groupKey = details.getAttribute('data-intercept-error-group-key');
          if (!groupKey) {
            return;
          }
          if (details.open) {
            openInterceptErrorGroupKeys.add(groupKey);
          } else {
            openInterceptErrorGroupKeys.delete(groupKey);
          }
        }, true);
      }
      if (refs.requestLinkDetailDialog) {
        refs.requestLinkDetailDialog.addEventListener('close', () => {
          openRequestLinkDetailSeq = null;
          requestLinkDetailLoadSequence += 1;
        });
        refs.requestLinkDetailDialog.addEventListener('click', (event) => {
          if (event.target === refs.requestLinkDetailDialog) {
            refs.requestLinkDetailDialog.close();
          }
        });
      }
      if (refs.themeToggleButton) {
        refs.themeToggleButton.addEventListener('click', toggleTheme);
      }
      [
        refs.reasoningInput,
        refs.reasoningMatchModeSelect,
        refs.interceptRuleModeSelect,
        refs.streamActionStrict502Input,
        refs.streamActionDisconnectInput,
        refs.streamActionContinuationRecoveryInput,
        refs.statusCodeInput,
        refs.guardRetryAttemptsInput,
        refs.capacityRetryEnabledInput,
        refs.capacityRetryMaxRetriesInput,
        refs.capacityRetryIntervalMsInput,
        refs.http429RetryEnabledInput,
        refs.http429RetryMaxRetriesInput,
        refs.http429RetryIntervalMsInput,
        refs.upstreamUnavailableRetryEnabledInput,
        refs.upstreamUnavailableRetryMaxRetriesInput,
        refs.upstreamUnavailableRetryIntervalMsInput,
        refs.http4xxRetryEnabledInput,
        refs.http4xxRetryMaxRetriesInput,
        refs.http4xxRetryIntervalMsInput,
        refs.http5xxRetryEnabledInput,
        refs.http5xxRetryMaxRetriesInput,
        refs.http5xxRetryIntervalMsInput,
        refs.errorMessageRetryEnabledInput,
        refs.errorMessageRetryMaxRetriesInput,
        refs.errorMessageRetryIntervalMsInput,
        refs.latencyGuardEnabledInput,
        refs.firstProgressTimeoutMsInput,
        refs.firstProgressActionSelect,
        refs.totalTimeoutMsInput,
      ].forEach((control) => {
        control.addEventListener('input', syncPolicySummaryFromForm);
        control.addEventListener('change', syncPolicySummaryFromForm);
      });
      refs.reasoningMatchModeSelect.addEventListener('change', syncReasoningMatchModeFromForm);
      refs.interceptRuleModeSelect.addEventListener('change', syncInterceptRuleModeFromForm);
      refs.observabilityPersistenceModeSelect.addEventListener('change', syncObservabilityModeFromForm);
      refs.latencyGuardEnabledInput.addEventListener('change', syncLatencyGuardControlsFromForm);
      refs.maxConcurrentRequestsEnabledInput.addEventListener('change', syncConcurrencyLimitControlsFromForm);
      refs.maxConcurrentRequestsInput.addEventListener('input', syncConcurrencyLimitControlsFromForm);
      for (const retryEnabledInput of [
        refs.capacityRetryEnabledInput,
        refs.http429RetryEnabledInput,
        refs.upstreamUnavailableRetryEnabledInput,
        refs.http4xxRetryEnabledInput,
        refs.http5xxRetryEnabledInput,
        refs.errorMessageRetryEnabledInput,
      ]) {
        retryEnabledInput.addEventListener('change', syncErrorRetryControlsFromForm);
      }
      refs.interceptStreamingInput.addEventListener('change', () => {
        syncInterceptModeValueFromForm();
        syncPolicySummaryFromForm();
        if (!refs.interceptStreamingInput.checked && !refs.interceptNonStreamingInput.checked) {
          setMessage('流式与非流式至少选择一个拦截目标。', 'error');
        }
      });
      refs.interceptNonStreamingInput.addEventListener('change', () => {
        syncInterceptModeValueFromForm();
        syncPolicySummaryFromForm();
        if (!refs.interceptStreamingInput.checked && !refs.interceptNonStreamingInput.checked) {
          setMessage('流式与非流式至少选择一个拦截目标。', 'error');
        }
      });
      refs.probeAutoEnabledInput.addEventListener('change', async () => {
        if (refs.probeAutoEnabledInput.checked && !hasSelectedProbeTargetFamilies()) {
          refs.probeAutoEnabledInput.checked = false;
          syncProbeEnabledValueFromForm();
          setMessage('开启自动探测前，至少选择一个探测目标模型。', 'error');
          return;
        }
        syncProbeEnabledValueFromForm();
        refs.probeAutoEnabledInput.disabled = true;
        setMessage('正在保存主动探针配置...', '');
        try {
          await persistActiveProbeConfigFromControls();
          setMessage('主动探针配置已保存，并已对当前 gateway 立即生效。', 'success');
        } catch (error) {
          refs.probeAutoEnabledInput.checked = !refs.probeAutoEnabledInput.checked;
          syncProbeEnabledValueFromForm();
          setMessage(error?.message || String(error), 'error');
        } finally {
          refs.probeAutoEnabledInput.disabled = false;
        }
      });
      refs.probeRunButton.addEventListener('click', runProbeNow);
      refs.reasoningRangeTodayButton.addEventListener('click', () => {
        const today = toLocalDateInputValue(new Date());
        setReasoningBehaviorDateRange(today, today);
        loadReasoningBehavior().catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.reasoningRangeWeekButton.addEventListener('click', () => {
        const today = new Date();
        const weekStart = new Date(today);
        weekStart.setDate(today.getDate() - 6);
        setReasoningBehaviorDateRange(toLocalDateInputValue(weekStart), toLocalDateInputValue(today));
        loadReasoningBehavior().catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.reasoningRangeApplyButton.addEventListener('click', () => {
        setReasoningBehaviorDateRange(
          refs.reasoningDateFromInput.value || null,
          refs.reasoningDateToInput.value || null,
        );
        loadReasoningBehavior().catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.reasoningExportJsonButton.addEventListener('click', () => {
        openReasoningBehaviorExport('json').catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.reasoningExportCsvButton.addEventListener('click', () => {
        openReasoningBehaviorExport('csv').catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.reasoningTokenTableLimitSelect.addEventListener('change', () => {
        renderReasoningTokenTable(latestReasoningTokenRows);
      });
      refs.reasoningCandidatePatternLimitSelect.addEventListener('change', () => {
        renderReasoningCandidatePatterns(latestReasoningCandidatePatternRows);
      });
      refs.reasoningRecentSamplesLimitSelect.addEventListener('change', () => {
        renderReasoningRecentSamples(latestReasoningRecentSampleRows);
      });
      refs.reasoningAnalyzeButton.addEventListener('click', () => {
        runReasoningFeatureAnalysis().catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.historicalImportRunButton.addEventListener('click', () => {
        runHistoricalImportAnalysis().catch((error) => setMessage(error?.message || String(error), 'error'));
      });
      refs.restoreButton.addEventListener('click', restoreConfig);
      document.addEventListener('visibilitychange', () => {
        if (document.hidden) {
          stopPolling();
          return;
        }
        scheduleLivePoll(0);
        scheduleHistoricalRefresh(0);
      });
      refs.suspiciousSamplesBody.addEventListener('click', (event) => {
        rememberEvidenceSummaryIntent(event, openSuspiciousEvidenceSampleKeys);
      });
      refs.suspiciousSamplesBody.addEventListener('toggle', (event) => {
        const details = event.target;
        if (!details || details.tagName !== 'DETAILS' || !details.classList.contains('evidence-details')) {
          return;
        }
        const sampleKey = details.getAttribute('data-sample-key');
        if (!sampleKey) {
          return;
        }
        if (details.open) {
          openSuspiciousEvidenceSampleKeys.add(sampleKey);
        } else {
          openSuspiciousEvidenceSampleKeys.delete(sampleKey);
        }
      });
      refs.probeSamplesBody.addEventListener('click', (event) => {
        rememberEvidenceSummaryIntent(event, openProbeEvidenceSampleKeys);
      });
      refs.probeSamplesBody.addEventListener('toggle', (event) => {
        const details = event.target;
        if (!details || details.tagName !== 'DETAILS' || !details.classList.contains('evidence-details')) {
          return;
        }
        const sampleKey = details.getAttribute('data-sample-key');
        if (!sampleKey) {
          return;
        }
        if (details.open) {
          openProbeEvidenceSampleKeys.add(sampleKey);
        } else {
          openProbeEvidenceSampleKeys.delete(sampleKey);
        }
      });

      Promise.allSettled([
        loadStatus({ refreshForm: true }),
        loadReasoningBehavior(),
        loadLatestHistoricalImport(),
        loadRequestLinks(),
        loadInterceptErrors(),
        loadLogs(false),
      ]).then((results) => {
        const failed = results.find((result) => result.status === 'rejected');
        if (failed) {
          setMessage(failed.reason?.message || String(failed.reason), 'error');
        }
        scheduleLivePoll();
        scheduleHistoricalRefresh();
      });
    </script>
  </body>
</html>`;
}

async function handleManagementRequest(runtime, req, res, requestUrl) {
  const pathname = normalizePath(requestUrl.pathname);

  if (req.method === "POST" && pathname.startsWith(`${ADMIN_BASE_PATH}/`)) {
    const rejection = getManagementMutationRejection(runtime, req);
    if (rejection) {
      jsonResponse(res, 403, {
        ok: false,
        error: {
          type: "access_denied",
          code: rejection.code,
          message: rejection.message,
        },
      });
      return true;
    }
  }

  if (pathname === FAVICON_PATH) {
    res.writeHead(204);
    res.end();
    return true;
  }

  if (pathname === UI_PATH) {
    htmlResponse(res, buildManagementHtml());
    return true;
  }

  if (pathname === STATUS_API_PATH && req.method === "GET") {
    const state = await readRuntimeState(runtime);
    await getLocalConfigModel(runtime);
    jsonResponse(res, 200, {
      ok: true,
      process_id: process.pid,
      listen: `${runtime.config.listen_host}:${runtime.config.listen_port}`,
      config: toPublicConfig(runtime.config),
      state,
      paths: {
        config_path: runtime.configPath,
        state_path: runtime.paths.statePath,
        state_root: runtime.paths.stateRoot,
        log_path: runtime.logPath,
      },
      metrics: buildMetricsSnapshot(runtime.monitor),
      reasoning_behavior: buildReasoningBehaviorRuntimeSnapshot(runtime),
      model_insights: buildModelInsightsSnapshot(runtime),
      active_probe: buildActiveProbeSnapshot(runtime),
      provider_pool_runtime: getProviderPoolRuntimeSnapshot(runtime.providerPoolRuntime),
      provider_pool_health: toPublicProviderPoolHealthSnapshot(
        getProviderPoolHealthSnapshot(runtime.providerPoolHealthRuntime),
      ),
      provider_pool_affinity: runtime.providerPoolAffinityStore.snapshot(),
    });
    return true;
  }

  if (pathname === REASONING_BEHAVIOR_API_PATH && req.method === "GET") {
    const dateFrom = normalizeDateKeyInput(requestUrl.searchParams.get("date_from"));
    const dateTo = normalizeDateKeyInput(requestUrl.searchParams.get("date_to"));
    const rangeDays = countInclusiveDateRangeDays(dateFrom, dateTo);
    if (
      rangeDays !== null &&
      rangeDays > REASONING_BEHAVIOR_MAX_INLINE_RANGE_DAYS
    ) {
      jsonResponse(
        res,
        200,
        buildReasoningRangeDegradePayload(
          runtime,
          dateFrom,
          dateTo,
          REASONING_BEHAVIOR_MAX_INLINE_RANGE_DAYS,
        ),
      );
      return true;
    }
    const samples =
      dateFrom || dateTo
        ? await readReasoningBehaviorSamplesByDateRange(runtime, dateFrom, dateTo)
        : runtime.reasoningBehavior.recent_samples;
    const snapshot = buildReasoningBehaviorSnapshotFromSamples(samples, {
      recent_limit: 50,
    });
    jsonResponse(res, 200, {
      ok: true,
      ...buildReasoningBehaviorMetadata(runtime),
      date_from: dateFrom,
      date_to: dateTo,
      ...snapshot,
    });
    return true;
  }

  if (pathname === `${REASONING_BEHAVIOR_API_PATH}/analyze` && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = body.length > 0 ? parseJsonSafely(body) : {};
    if (body.length > 0 && !payload) {
      jsonResponse(res, 400, {
        ok: false,
        error: {
          type: "invalid_request",
          code: "invalid_json",
          message: "reasoning 特征分析请求必须是有效 JSON。",
        },
      });
      return true;
    }
    const profile = buildReasoningAnalysisProfile(payload || {}, "runtime");
    const dateFrom = profile.filters.date_from;
    const dateTo = profile.filters.date_to;
    const rangeDays = countInclusiveDateRangeDays(dateFrom, dateTo);
    if (
      rangeDays !== null &&
      rangeDays > REASONING_BEHAVIOR_MAX_INLINE_RANGE_DAYS
    ) {
      jsonResponse(res, 200, {
        ok: true,
        ...buildFeatureAnalysisFromSamples([], profile),
        analysis_value: "partial",
        conclusion: "insufficient_fields",
        decision_reason: "分析时间段过大，已跳过明细读取；请缩小时间段后再运行特征分析。",
      });
      return true;
    }
    const samples =
      dateFrom || dateTo
        ? await readReasoningBehaviorSamplesByDateRange(runtime, dateFrom, dateTo)
        : runtime.reasoningBehavior.recent_samples;
    jsonResponse(res, 200, buildFeatureAnalysisFromSamples(samples, profile));
    return true;
  }

  if (pathname === REASONING_BEHAVIOR_EXPORT_API_PATH && req.method === "GET") {
    const format = `${requestUrl.searchParams.get("format") || "json"}`.trim().toLowerCase();
    const dateFrom = normalizeDateKeyInput(requestUrl.searchParams.get("date_from"));
    const dateTo = normalizeDateKeyInput(requestUrl.searchParams.get("date_to"));
    const rangeDays = countInclusiveDateRangeDays(dateFrom, dateTo);
    if (
      rangeDays !== null &&
      rangeDays >= REASONING_BEHAVIOR_BACKGROUND_EXPORT_MIN_DAYS
    ) {
      const job = startReasoningExportJob(runtime, {
        format,
        dateFrom,
        dateTo,
      });
      jsonResponse(res, 202, {
        ok: true,
        ...buildReasoningBehaviorMetadata(runtime),
        date_from: dateFrom,
        date_to: dateTo,
        background_export: true,
        message: "已创建后台导出任务，可以继续正常使用 gateway。",
        export_job: buildReasoningExportJobPublic(job),
      });
      return true;
    }
    const samples = await readReasoningBehaviorSamplesByDateRange(runtime, dateFrom, dateTo);
    const snapshot = buildReasoningBehaviorSnapshotFromSamples(samples, {
      recent_limit: Math.min(samples.length, 200),
    });
    if (format === "csv") {
      const csvText = buildReasoningBehaviorCsv(samples);
      res.writeHead(200, {
        "content-type": "text/csv; charset=utf-8",
        "cache-control": "no-store, max-age=0",
        pragma: "no-cache",
      });
      res.end(csvText);
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      exported_at: new Date().toISOString(),
      ...buildReasoningBehaviorMetadata(runtime),
      date_from: dateFrom,
      date_to: dateTo,
      schema_version: REASONING_BEHAVIOR_SCHEMA_VERSION,
      ...snapshot,
      samples,
    });
    return true;
  }

  const exportJobStatusMatch = pathname.match(
    /^\/__codex_retry_gateway\/api\/analytics\/reasoning\/export\/jobs\/([^/]+)$/,
  );
  if (exportJobStatusMatch && req.method === "GET") {
    const jobId = decodeURIComponent(exportJobStatusMatch[1]);
    const job = runtime.reasoningBehavior.export_jobs.get(jobId);
    if (!job) {
      jsonResponse(res, 404, {
        ok: false,
        error: {
          type: "not_found",
          code: "reasoning_export_job_not_found",
          message: "未找到 reasoning 导出任务。",
        },
      });
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      ...buildReasoningBehaviorMetadata(runtime),
      export_job: buildReasoningExportJobPublic(job),
    });
    return true;
  }

  const exportJobDownloadMatch = pathname.match(
    /^\/__codex_retry_gateway\/api\/analytics\/reasoning\/export\/jobs\/([^/]+)\/download$/,
  );
  if (exportJobDownloadMatch && req.method === "GET") {
    const jobId = decodeURIComponent(exportJobDownloadMatch[1]);
    const job = runtime.reasoningBehavior.export_jobs.get(jobId);
    if (!job || job.status !== "completed" || !job.output_path) {
      jsonResponse(res, 404, {
        ok: false,
        error: {
          type: "not_found",
          code: "reasoning_export_job_not_ready",
          message: "reasoning 导出任务尚未完成或文件不存在。",
        },
      });
      return true;
    }
    const content = await readFile(job.output_path, "utf8");
    const contentType =
      job.format === "csv" ? "text/csv; charset=utf-8" : "application/json; charset=utf-8";
    res.writeHead(200, {
      "content-type": contentType,
      "cache-control": "no-store, max-age=0",
      pragma: "no-cache",
      "content-disposition": `attachment; filename="reasoning-export-${job.date_from}-${job.date_to}.${job.format}"`,
    });
    res.end(content);
    return true;
  }

  if (pathname === `${HISTORICAL_IMPORT_API_PATH}/run` && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = body.length > 0 ? parseJsonSafely(body) : {};
    if (body.length > 0 && !payload) {
      jsonResponse(res, 400, {
        ok: false,
        error: {
          type: "invalid_request",
          code: "invalid_json",
          message: "历史导入分析请求必须是有效 JSON。",
        },
      });
      return true;
    }
    const job = startHistoricalImportJob(runtime, payload || {});
    jsonResponse(res, 202, {
      ok: true,
      message: "历史导入分析已在后台开始，可以继续正常使用 gateway。",
      import_job: buildHistoricalImportJobPublic(job),
    });
    return true;
  }

  if (pathname === `${HISTORICAL_IMPORT_API_PATH}/analyze` && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = body.length > 0 ? parseJsonSafely(body) : {};
    if (body.length > 0 && !payload) {
      jsonResponse(res, 400, {
        ok: false,
        error: {
          type: "invalid_request",
          code: "invalid_json",
          message: "历史导入特征分析请求必须是有效 JSON。",
        },
      });
      return true;
    }
    const requestedJobId = normalizeNonEmptyString(payload?.job_id);
    const job = requestedJobId
      ? runtime.historicalImports.jobs.get(requestedJobId)
      : [...runtime.historicalImports.jobs.values()].sort((left, right) =>
          `${right.created_at || ""}`.localeCompare(`${left.created_at || ""}`),
        )[0] || null;
    if (!job) {
      jsonResponse(res, 404, {
        ok: false,
        error: {
          type: "not_found",
          code: "historical_import_job_not_found",
          message: "未找到可分析的历史导入任务。",
        },
      });
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      ...buildHistoricalFeatureAnalysisFromJob(job, payload || {}),
    });
    return true;
  }

  if (pathname === `${HISTORICAL_IMPORT_API_PATH}/latest` && req.method === "GET") {
    const latestJob =
      [...runtime.historicalImports.jobs.values()].sort((left, right) =>
        `${right.created_at || ""}`.localeCompare(`${left.created_at || ""}`),
      )[0] || null;
    jsonResponse(res, 200, {
      ok: true,
      import_job: latestJob
        ? buildHistoricalImportJobPublic(latestJob)
        : runtime.historicalImports.last_summary,
    });
    return true;
  }

  const importJobStatusMatch = pathname.match(
    /^\/__codex_retry_gateway\/api\/analytics\/imports\/jobs\/([^/]+)$/,
  );
  if (importJobStatusMatch && req.method === "GET") {
    const jobId = decodeURIComponent(importJobStatusMatch[1]);
    const job = runtime.historicalImports.jobs.get(jobId);
    if (!job) {
      jsonResponse(res, 404, {
        ok: false,
        error: {
          type: "not_found",
          code: "historical_import_job_not_found",
          message: "未找到历史导入分析任务。",
        },
      });
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      import_job: buildHistoricalImportJobPublic(job),
    });
    return true;
  }

  if (pathname === LOGS_API_PATH && req.method === "GET") {
    const sinceSeqRaw = requestUrl.searchParams.get("since_seq");
    const sinceSeq = sinceSeqRaw === null ? null : Number.parseInt(sinceSeqRaw, 10);
    jsonResponse(res, 200, {
      ok: true,
      ...buildLogsSnapshot(runtime.monitor, Number.isInteger(sinceSeq) ? sinceSeq : null),
    });
    return true;
  }

  if (pathname === CONFIG_API_PATH && req.method === "GET") {
    jsonResponse(res, 200, {
      ok: true,
      config: toPublicConfig(runtime.config),
    });
    return true;
  }

  if (pathname === INTERCEPT_ERRORS_API_PATH) {
    if (req.method !== "GET") {
      res.setHeader("allow", "GET");
      jsonResponse(res, 405, {
        ok: false,
        error: {
          type: "method_not_allowed",
          code: "intercept_errors_method_not_allowed",
          message: "拦截报错只支持 GET。",
        },
      });
      return true;
    }
    pruneAndPersistInterceptErrorStore(runtime);
    jsonResponse(res, 200, {
      ok: true,
      ...buildInterceptErrorsSnapshot(runtime.interceptErrors, {
        groupLimit: requestUrl.searchParams.get("group_limit"),
        perGroupLimit: requestUrl.searchParams.get("per_group_limit"),
      }),
    });
    return true;
  }

  if (pathname.startsWith(`${REQUEST_LINKS_API_PATH}/`)) {
    if (req.method !== "GET") {
      res.setHeader("allow", "GET");
      jsonResponse(res, 405, {
        ok: false,
        error: {
          type: "method_not_allowed",
          code: "request_link_method_not_allowed",
          message: "请求详情只支持 GET。",
        },
      });
      return true;
    }
    const rawSeq = pathname.slice(REQUEST_LINKS_API_PATH.length + 1);
    const seq = /^\d+$/.test(rawSeq) ? Number(rawSeq) : null;
    const entry = Number.isSafeInteger(seq)
      ? runtime.monitor.request_link_entries.find((candidate) => candidate.seq === seq)
      : null;
    if (!entry) {
      jsonResponse(res, 404, {
        ok: false,
        error: {
          type: "not_found",
          code: "request_link_not_found",
          message: "未找到该请求详情，记录可能已超过最近 100 条保留范围。",
        },
      });
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      entry: buildRequestLinkDetail(entry, runtime),
    });
    return true;
  }

  if (pathname === REQUEST_LINKS_API_PATH) {
    if (req.method !== "GET") {
      res.setHeader("allow", "GET");
      jsonResponse(res, 405, {
        ok: false,
        error: {
          type: "method_not_allowed",
          code: "request_links_method_not_allowed",
          message: "请求列表只支持 GET。",
        },
      });
      return true;
    }
    jsonResponse(res, 200, {
      ok: true,
      ...buildRequestLinksSnapshot(
        runtime,
        requestUrl.searchParams.get("limit"),
        {
          queueOffset: requestUrl.searchParams.get("queue_offset"),
          queueLimit: requestUrl.searchParams.get("queue_limit"),
        },
      ),
    });
    return true;
  }

  if (pathname === PROVIDER_POOL_HEALTH_RELEASE_API_PATH && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = parseJsonSafely(body);
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
      jsonResponse(res, 400, {
        ok: false,
        error: {
          type: "provider_pool_health_error",
          code: "invalid_json",
          message: "健康解除请求必须是有效 JSON 对象",
        },
      });
      return true;
    }
    try {
      assertProviderPoolKeys(payload, ["feature", "scope"], "request");
      if (payload.feature !== "cooldown" && payload.feature !== "circuit_breaker") {
        throw new Error("feature 必须是 cooldown 或 circuit_breaker");
      }
      const scope = resolveCurrentProviderPoolHealthScope(runtime, payload.scope);
      const result = manualReleaseProviderPoolHealth(runtime.providerPoolHealthRuntime, {
        feature: payload.feature,
        scope,
      });
      scheduleProviderPoolHealthDeadline(runtime);
      wakeProviderPoolDispatch(runtime);
      jsonResponse(res, 200, {
        ok: true,
        changed: result.changed,
        state: result.state,
        scope: projectProviderPoolHealthScope(scope),
        provider_pool_health: toPublicProviderPoolHealthSnapshot(
          getProviderPoolHealthSnapshot(runtime.providerPoolHealthRuntime),
        ),
      });
    } catch (error) {
      jsonResponse(res, 400, {
        ok: false,
        error: {
          type: "provider_pool_health_error",
          code: "invalid_health_release",
          message: error?.message || "健康解除请求无效",
        },
      });
    }
    return true;
  }
  if (pathname === PROVIDER_POOL_HEALTH_RELEASE_API_PATH) {
    res.setHeader("allow", "POST");
    jsonResponse(res, 405, {
      ok: false,
      error: {
        type: "method_not_allowed",
        code: "provider_pool_health_release_method_not_allowed",
        message: "健康解除只支持 POST",
      },
    });
    return true;
  }

  if (pathname === CONFIG_API_PATH && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = parseJsonSafely(body);
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
      jsonResponse(res, 400, {
        error: {
          message: "配置保存请求必须是有效 JSON 对象",
          code: "invalid_json",
        },
      });
      return true;
    }

    let nextConfig;
    try {
      nextConfig = await enqueueRuntimeConfigUpdate(runtime, payload);
    } catch (error) {
      if (error?.code === "config_revision_conflict") {
        jsonResponse(res, 409, {
          ok: false,
          error: {
            message: error?.message || "配置已被其它请求更新，请刷新后重试",
            type: "config_error",
            code: "config_revision_conflict",
            current_revision: error.current_revision,
          },
        });
        return true;
      }
      if (error?.code === "invalid_config") {
        jsonResponse(res, 400, {
          error: {
            message: error?.message || String(error),
            code: "invalid_config",
          },
        });
        return true;
      }
      if (error?.code === "config_write_failed") {
        jsonResponse(res, 500, {
          error: {
            message: "配置文件写入失败，当前配置未变更",
            type: "config_error",
            code: "config_write_failed",
          },
        });
        return true;
      }
      throw error;
    }
    const ruleTarget =
      nextConfig.intercept_rule_mode === INTERCEPT_RULE_MODE_FINAL_ONLY_HIGH_XHIGH
        ? "final_answer_only_high_xhigh efforts=high,xhigh exclude_reasoning_tokens=0"
        : normalizeReasoningMatchMode(nextConfig.reasoning_match_mode) === REASONING_MATCH_MODE_FORMULA_518N_MINUS_2
          ? "reasoning_formula=518*n-2"
          : `reasoning_equals=${nextConfig.reasoning_equals.join(",")}`;
    runtime.logger(
      `[config] updated intercept_rule_mode=${nextConfig.intercept_rule_mode} reasoning_match_mode=${nextConfig.reasoning_match_mode} rule_target=${ruleTarget} stream_action=${nextConfig.stream_action} retry_upstream_capacity_errors=${nextConfig.retry_upstream_capacity_errors !== false} endpoints=${nextConfig.endpoints.join(",")}`,
    );
    const state = await readRuntimeState(runtime);
    jsonResponse(res, 200, {
      ok: true,
      message: "配置已保存并立即生效",
      config: toPublicConfig(nextConfig),
      state,
      paths: {
        config_path: runtime.configPath,
        state_path: runtime.paths.statePath,
        state_root: runtime.paths.stateRoot,
        log_path: runtime.logPath,
      },
      metrics: buildMetricsSnapshot(runtime.monitor),
      reasoning_behavior: buildReasoningBehaviorRuntimeSnapshot(runtime),
      model_insights: buildModelInsightsSnapshot(runtime),
      active_probe: buildActiveProbeSnapshot(runtime),
      provider_pool_runtime: getProviderPoolRuntimeSnapshot(runtime.providerPoolRuntime),
      provider_pool_health: toPublicProviderPoolHealthSnapshot(
        getProviderPoolHealthSnapshot(runtime.providerPoolHealthRuntime),
      ),
      provider_pool_affinity: runtime.providerPoolAffinityStore.snapshot(),
    });
    return true;
  }

  if (pathname === PROBE_RUN_API_PATH && req.method === "POST") {
    const body = await readRequestBody(req, runtime.config.request_body_limit_bytes);
    const payload = body.length > 0 ? parseJsonSafely(body) : {};
    if (body.length > 0 && !payload) {
      jsonResponse(res, 400, {
        error: {
          message: "主动探针请求必须是有效 JSON",
          code: "invalid_json",
        },
      });
      return true;
    }
    const nextActiveProbe =
      payload?.active_probe === undefined
        ? runtime.config.active_probe
        : normalizeActiveProbeConfig({
            ...runtime.config.active_probe,
            ...payload.active_probe,
          });
    if (runtime.probeMonitor.running) {
      const state = await readRuntimeState(runtime);
      jsonResponse(res, 409, {
        ok: false,
        message: "主动探针正在运行中，请稍后再试",
        config: toPublicConfig(runtime.config),
        state,
        paths: {
          config_path: runtime.configPath,
          state_path: runtime.paths.statePath,
          state_root: runtime.paths.stateRoot,
          log_path: runtime.logPath,
        },
        metrics: buildMetricsSnapshot(runtime.monitor),
        reasoning_behavior: buildReasoningBehaviorRuntimeSnapshot(runtime),
        model_insights: buildModelInsightsSnapshot(runtime),
        active_probe: buildActiveProbeSnapshot(runtime),
      });
      return true;
    }
    safeRunActiveProbeOnce(runtime, {
      manual: true,
      activeProbeConfig: nextActiveProbe,
    }).catch((error) => {
      runtime.logger(`[probe-error] ${error?.stack || error}`);
    });
    const state = await readRuntimeState(runtime);
    jsonResponse(res, 202, {
      ok: true,
      message: "主动探针已开始，请稍后查看状态",
      config: toPublicConfig(runtime.config),
      state,
      paths: {
        config_path: runtime.configPath,
        state_path: runtime.paths.statePath,
        state_root: runtime.paths.stateRoot,
        log_path: runtime.logPath,
      },
      metrics: buildMetricsSnapshot(runtime.monitor),
      reasoning_behavior: buildReasoningBehaviorRuntimeSnapshot(runtime),
      model_insights: buildModelInsightsSnapshot(runtime),
      active_probe: buildActiveProbeSnapshot(runtime),
    });
    return true;
  }

  if (pathname === RESTORE_API_PATH && req.method === "POST") {
    const state = await readRuntimeState(runtime);
    if (!state) {
      jsonResponse(res, 409, {
        error: {
          message: "当前未检测到安装状态，无法恢复 Codex 原设置",
          code: "state_not_found",
        },
      });
      return true;
    }

    await restoreRuntimeState(runtime, state);
    runtime.logger(`[restore] restored via UI state_root=${runtime.paths.stateRoot}`);
    jsonResponse(res, 202, {
      ok: true,
      message: "原设置已恢复，gateway 即将关闭",
    });
    res.on("finish", () => {
      const exitTimer = setTimeout(() => {
        requestGatewayShutdown(runtime, 0);
      }, 120);
      exitTimer.unref();
    });
    return true;
  }

  return false;
}

function buildUpstreamUrl(baseUrl, requestUrl) {
  const upstream = new URL(baseUrl);
  const normalizedBasePath = upstream.pathname.endsWith("/")
    ? upstream.pathname.slice(0, -1)
    : upstream.pathname;
  const incomingPath = requestUrl.pathname;

  let finalPath = incomingPath;
  if (normalizedBasePath && normalizedBasePath !== "/") {
    if (incomingPath.startsWith(`${normalizedBasePath}/`) || incomingPath === normalizedBasePath) {
      finalPath = incomingPath;
    } else if (normalizedBasePath.endsWith("/v1") && incomingPath.startsWith("/v1/")) {
      finalPath = `${normalizedBasePath}${incomingPath.slice(3)}`;
    } else {
      finalPath = `${normalizedBasePath}${incomingPath}`;
    }
  }

  upstream.pathname = finalPath;
  upstream.search = requestUrl.search;
  return upstream.toString();
}

function isProviderPoolSupportedPath(pathname) {
  return PROVIDER_POOL_SUPPORTED_PATHS.has(normalizePath(pathname));
}

function createProviderPoolDispatchError(message, code, statusCode = 503) {
  const error = new Error(message);
  error.code = code;
  error.statusCode = statusCode;
  error.errorType = "provider_pool_error";
  return error;
}

function createGatewayShuttingDownError() {
  const error = createProviderPoolDispatchError(
    "gateway is shutting down",
    "gateway_shutting_down",
  );
  error.errorType = "codex_retry_gateway_error";
  return error;
}

function buildProviderPoolRouteRuntimeIdentity(providerRuntimeIdentity, routeId, routedModel) {
  return JSON.stringify([
    "route",
    providerRuntimeIdentity,
    routeId || "passthrough",
    routeId ? routedModel || "" : "",
  ]);
}

function buildProviderPoolHealthConfig(providerPoolRuntime, providerPool) {
  const sourcePool = providerPool || {};
  const runtimeProviders = providerPoolRuntime?.providers || [];
  const runtimeProviderById = new Map(
    runtimeProviders.map((provider) => [provider.id, provider]),
  );
  const providers = (sourcePool.providers || []).map((provider) => {
    const runtimeProvider = runtimeProviderById.get(provider.id);
    const accounts = (provider.accounts || []).map((account) => {
      const runtimeAccount = runtimeProvider?.accountById?.get(account.id);
      return {
        id: account.id,
        enabled: account.enabled !== false,
        runtime_identity: runtimeAccount?.runtimeIdentity || account.id,
      };
    });
    return {
      id: provider.id,
      cooldown_mode: provider.cooldown_mode,
      circuit_breaker_mode: provider.circuit_breaker_mode,
      runtime_identity: runtimeProvider?.runtimeIdentity || provider.id,
      accounts,
      model_routing: {
        routes: [
          {
            id: "passthrough",
            runtime_identity: buildProviderPoolRouteRuntimeIdentity(
              runtimeProvider?.runtimeIdentity || provider.id,
              null,
              null,
            ),
          },
          ...(provider.model_routing?.routes || []).map((route) => ({
            id: route.id,
            runtime_identity: buildProviderPoolRouteRuntimeIdentity(
              runtimeProvider?.runtimeIdentity || provider.id,
              route.id,
              route.routed_model,
            ),
          })),
        ],
      },
    };
  });
  return {
    cooldown: sourcePool.cooldown,
    circuit_breaker: sourcePool.circuit_breaker,
    providers,
  };
}

function retireDrainedProviderPoolHealthIdentities(runtime, providerPoolRuntime) {
  if (!runtime.providerPoolHealthRuntime || !providerPoolRuntime) return;
  const retire = (identity) => {
    try {
      retireProviderPoolHealthIdentity(runtime.providerPoolHealthRuntime, identity);
    } catch {
      try {
        runtime.logger("[provider-pool-health] phase=identity_retire code=record_failed");
      } catch {
        // 健康 tombstone 清理失败不能影响配置发布。
      }
    }
  };
  for (const provider of providerPoolRuntime.providers) {
    if (provider.identityEntry.inflight === 0) {
      retire({
        kind: "provider",
        providerId: provider.id,
        providerRuntimeIdentity: provider.runtimeIdentity,
      });
    }
    for (const account of provider.accounts) {
      if (account.identityEntry.inflight === 0) {
        retire({
          kind: "account",
          providerId: provider.id,
          accountId: account.id,
          providerRuntimeIdentity: provider.runtimeIdentity,
          accountRuntimeIdentity: account.runtimeIdentity,
        });
      }
    }
    retire({
      kind: "route",
      providerId: provider.id,
      accountId: null,
      routeId: "passthrough",
      providerRuntimeIdentity: provider.runtimeIdentity,
      routeRuntimeIdentity: buildProviderPoolRouteRuntimeIdentity(
        provider.runtimeIdentity,
        null,
        null,
      ),
    });
    for (const route of provider.config.model_routing?.routes || []) {
      retire({
        kind: "route",
        providerId: provider.id,
        accountId: null,
        routeId: route.id,
        providerRuntimeIdentity: provider.runtimeIdentity,
        routeRuntimeIdentity: buildProviderPoolRouteRuntimeIdentity(
          provider.runtimeIdentity,
          route.id,
          route.routed_model,
        ),
      });
    }
  }
}

function projectProviderPoolHealthScope(scope) {
  return {
    kind: scope.kind,
    provider_id: scope.providerId,
    account_id: scope.accountId || null,
    route_id: scope.routeId || null,
  };
}

function toPublicProviderPoolHealthSnapshot(snapshot) {
  const projectEntry = (entry) => ({
    scope: projectProviderPoolHealthScope(entry.scope),
    state: entry.state,
    epoch: entry.epoch,
    deadline_ms: entry.deadlineMs,
    remaining_ms: entry.remainingMs,
    half_open_occupied: entry.halfOpenOccupied,
    recovery_factor_bps: entry.recoveryFactorBps,
    last_failure_at_ms: entry.lastFailureAtMs,
    counters: { ...entry.counters },
  });
  return {
    now_ms: snapshot.nowMs,
    cooldown_enabled: snapshot.cooldownEnabled,
    circuit_breaker_enabled: snapshot.circuitBreakerEnabled,
    next_deadline_ms: snapshot.nextDeadlineMs,
    cooldowns: snapshot.cooldowns.map(projectEntry),
    breakers: snapshot.breakers.map(projectEntry),
    history: snapshot.history.map((entry) => ({
      ...entry,
      scope: projectProviderPoolHealthScope(entry.scope),
    })),
  };
}

function resolveCurrentProviderPoolHealthScope(runtime, input) {
  assertProviderPoolKeys(
    input,
    ["kind", "provider_id", "account_id", "route_id"],
    "scope",
  );
  const kind = input.kind;
  if (kind !== "provider" && kind !== "account" && kind !== "route") {
    throw new Error("scope.kind 必须是 provider、account 或 route");
  }
  const providerId = normalizeProviderPoolId(input.provider_id, "scope.provider_id");
  const provider = runtime.providerPoolRuntime?.providerById?.get(providerId);
  if (!provider) throw new Error("scope.provider_id 不存在或当前未启用");
  const resolved = {
    kind,
    providerId,
    accountId: null,
    routeId: null,
    providerRuntimeIdentity: provider.runtimeIdentity,
    accountRuntimeIdentity: null,
    routeRuntimeIdentity: null,
  };
  if (kind === "account") {
    const accountId = normalizeProviderPoolId(input.account_id, "scope.account_id");
    const account = provider.accountById.get(accountId);
    if (!account) throw new Error("scope.account_id 不存在");
    resolved.accountId = accountId;
    resolved.accountRuntimeIdentity = account.runtimeIdentity;
  }
  if (kind === "route") {
    const routeId = normalizeProviderPoolText(
      input.route_id,
      "",
      "scope.route_id",
      { maximumLength: 256 },
    );
    if (routeId === "passthrough") {
      resolved.routeId = routeId;
      resolved.routeRuntimeIdentity = buildProviderPoolRouteRuntimeIdentity(
        provider.runtimeIdentity,
        null,
        null,
      );
    } else {
      const route = provider.config.model_routing?.routes?.find((item) => item.id === routeId);
      if (!route) throw new Error("scope.route_id 不存在");
      resolved.routeId = route.id;
      resolved.routeRuntimeIdentity = buildProviderPoolRouteRuntimeIdentity(
        provider.runtimeIdentity,
        route.id,
        route.routed_model,
      );
    }
  }
  return resolved;
}

function buildProviderPoolHealthHooks(runtime) {
  return {
    getDecision(target, options = {}) {
      if (!runtime.providerPoolHealthRuntime) {
        return {
          allowed: true,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: options.configuredConcurrency,
        };
      }
      return getProviderPoolHealthDecision(
        runtime.providerPoolHealthRuntime,
        target,
        options,
      );
    },
    reserve(target) {
      if (!runtime.providerPoolHealthRuntime) {
        return { allowed: true, recoveryFactorBps: 10_000 };
      }
      return tryAcquireProviderPoolHealthProbe(
        runtime.providerPoolHealthRuntime,
        target,
      );
    },
    releaseProbe(token) {
      if (!runtime.providerPoolHealthRuntime) return false;
      return releaseProviderPoolHealthProbe(runtime.providerPoolHealthRuntime, token);
    },
    retireIdentity(identity) {
      if (!runtime.providerPoolHealthRuntime) return null;
      return retireProviderPoolHealthIdentity(
        runtime.providerPoolHealthRuntime,
        identity,
      );
    },
  };
}

function wakeProviderPoolDispatch(runtime) {
  if (runtime.providerPoolRuntime?.acceptingDispatch) {
    drainProviderPoolDispatchWaiters(runtime.providerPoolRuntime);
  }
}

function scheduleProviderPoolHealthDeadline(runtime) {
  if (runtime.providerPoolHealthTimer) {
    clearTimeout(runtime.providerPoolHealthTimer);
    runtime.providerPoolHealthTimer = null;
  }
  const healthRuntime = runtime.providerPoolHealthRuntime;
  if (!healthRuntime || runtime.shutting_down) return;
  const snapshot = getProviderPoolHealthSnapshot(healthRuntime);
  if (!Number.isFinite(snapshot.nextDeadlineMs)) return;
  const delayMs = Math.max(
    0,
    Math.min(PROVIDER_POOL_MAX_TIMER_MS, snapshot.nextDeadlineMs - Date.now()),
  );
  runtime.providerPoolHealthTimer = setTimeout(() => {
    runtime.providerPoolHealthTimer = null;
    refreshProviderPoolHealth(healthRuntime);
    wakeProviderPoolDispatch(runtime);
    scheduleProviderPoolHealthDeadline(runtime);
  }, delayMs);
  runtime.providerPoolHealthTimer.unref?.();
}

function scheduleProviderPoolAffinityCleanup(runtime) {
  if (runtime.providerPoolAffinityTimer) {
    clearTimeout(runtime.providerPoolAffinityTimer);
    runtime.providerPoolAffinityTimer = null;
  }
  if (!runtime.providerPoolAffinityStore || runtime.shutting_down) return;
  const snapshot = runtime.providerPoolAffinityStore.snapshot();
  const delayMs = Math.max(
    0,
    Math.min(PROVIDER_POOL_MAX_TIMER_MS, snapshot.nextCleanupAtMs - Date.now()),
  );
  runtime.providerPoolAffinityTimer = setTimeout(() => {
    runtime.providerPoolAffinityTimer = null;
    try {
      runtime.providerPoolAffinityStore.cleanupIfDue();
    } catch {
      try {
        runtime.logger("[provider-pool-affinity] phase=cleanup code=cleanup_failed");
      } catch {
        // affinity 清理故障不能影响代理主链。
      }
    }
    scheduleProviderPoolAffinityCleanup(runtime);
  }, delayMs);
  runtime.providerPoolAffinityTimer.unref?.();
}

function publishProviderPoolAffinityConfig(runtime) {
  runtime.providerPoolAffinityStore.updateConfig(
    runtime.config.provider_pool?.stateful_affinity || {},
  );
  scheduleProviderPoolAffinityCleanup(runtime);
}

function createGatewayProviderPoolHealthRuntime(runtime) {
  const providerPoolRuntime = runtime.providerPoolRuntime;
  const providerPool = runtime.config.provider_pool || {};
  const healthRuntime = createProviderPoolHealthRuntime(
    buildProviderPoolHealthConfig(providerPoolRuntime, providerPool),
    {
      onWake: () => {
        wakeProviderPoolDispatch(runtime);
        scheduleProviderPoolHealthDeadline(runtime);
      },
    },
  );
  runtime.providerPoolHealthRuntime = healthRuntime;
  if (providerPoolRuntime) {
    setProviderPoolRuntimeHealthHooks(
      providerPoolRuntime,
      buildProviderPoolHealthHooks(runtime),
    );
  }
  scheduleProviderPoolHealthDeadline(runtime);
  return healthRuntime;
}

function publishProviderPoolHealthConfig(runtime) {
  const nextHealthConfig = buildProviderPoolHealthConfig(
    runtime.providerPoolRuntime,
    runtime.config.provider_pool || {},
  );
  if (!runtime.providerPoolHealthRuntime) {
    createGatewayProviderPoolHealthRuntime(runtime);
    return;
  }
  updateProviderPoolHealthConfig(runtime.providerPoolHealthRuntime, nextHealthConfig);
  if (runtime.providerPoolRuntime) {
    setProviderPoolRuntimeHealthHooks(
      runtime.providerPoolRuntime,
      buildProviderPoolHealthHooks(runtime),
    );
  }
  scheduleProviderPoolHealthDeadline(runtime);
}

const PROVIDER_POOL_AUTH_ERROR_CODES = new Set([
  "authentication_error",
  "invalid_api_key",
  "invalid_authentication",
  "unauthorized",
]);
const PROVIDER_POOL_MODEL_ERROR_CODES = new Set([
  "invalid_model",
  "model_not_found",
  "model_not_supported",
  "unsupported_model",
]);

function extractProviderPoolErrorEnvelope(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) return null;
  if (payload.error && typeof payload.error === "object" && !Array.isArray(payload.error)) {
    return payload.error;
  }
  if (
    payload.response?.error &&
    typeof payload.response.error === "object" &&
    !Array.isArray(payload.response.error)
  ) {
    return payload.response.error;
  }
  if (
    (payload.type === "error" || payload.type === "response.failed") &&
    typeof payload.code === "string"
  ) {
    return payload;
  }
  return null;
}

function classifyProviderPoolHealthFailure(status, payload, _upstreamPolicy) {
  const envelope = extractProviderPoolErrorEnvelope(payload);
  const errorCode = typeof envelope?.code === "string"
    ? envelope.code.trim().toLowerCase()
    : "";
  if (status === 401 || PROVIDER_POOL_AUTH_ERROR_CODES.has(errorCode)) return "auth";
  if (status === 429) return "http_429";
  if (PROVIDER_POOL_MODEL_ERROR_CODES.has(errorCode)) return "model_error";
  if (payloadHasUpstreamCapacityErrorCode(payload)) return "capacity";
  if (Number.isInteger(status) && status >= 500 && status <= 599) return "http_5xx";
  return null;
}

function buildProviderPoolHealthOutcomeTarget(lease) {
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

function writeProviderPoolAttemptHealthAfter(sample, outcome, mutation = null) {
  if (!sample) return;
  sample.health_after = {
    outcome,
    family: normalizeNonEmptyString(mutation?.family),
    ignored: mutation?.ignored === true,
    duplicate: mutation?.duplicate === true,
    provider_cooldown_activated: mutation?.providerCooldownActivated === true,
    applied_probe_claims: Number.isSafeInteger(mutation?.appliedProbeClaims)
      ? mutation.appliedProbeClaims
      : null,
    recovery_advanced: Number.isSafeInteger(mutation?.recoveryAdvanced)
      ? mutation.recoveryAdvanced
      : null,
  };
}

function createProviderPoolAttemptHealthRecorder(runtime, lease, requestTracking, sample) {
  let settled = false;
  const target = buildProviderPoolHealthOutcomeTarget(lease);
  const logRecordFailure = (phase) => {
    try {
      runtime.logger(`[provider-pool-health] phase=${phase} code=record_failed`);
    } catch {
      // 健康观测故障不能覆盖代理终态。
    }
  };
  return {
    get settled() {
      return settled;
    },
    recordResponse({
      status,
      payload = null,
      upstreamPolicy = null,
      headers = null,
      successfulResponse = null,
    }) {
      if (settled) return null;
      settled = true;
      const family = classifyProviderPoolHealthFailure(status, payload, upstreamPolicy);
      const hasErrorEnvelope = Boolean(extractProviderPoolErrorEnvelope(payload));
      const inferredSuccessfulResponse =
        Number.isInteger(status) &&
        status >= 200 &&
        status < 300 &&
        !hasErrorEnvelope &&
        !hasExplicitResponseFailureSemantics(payload);
      // Responses SSE 必须由终态解析器确认成功，显式 false 不能被 HTTP 2xx 覆盖。
      const shouldRecordSuccess =
        successfulResponse === true ||
        (successfulResponse == null && inferredSuccessfulResponse);
      try {
        if (
          lease.healthRouteKnown === false &&
          (family === "model_error" || family === "capacity")
        ) {
          writeProviderPoolAttemptHealthAfter(sample, family, {
            family,
            ignored: true,
          });
          return null;
        }
        if (family) {
          const mutation = recordProviderPoolHealthFailure(runtime.providerPoolHealthRuntime, {
            ...target,
            gatewayRequestId: requestTracking.gateway_request_id,
            family,
            retryAfterMs: family === "http_429"
              ? parseRetryAfterMs(headers?.get?.("retry-after"))
              : null,
            probeToken: lease.healthProbeToken,
          });
          writeProviderPoolAttemptHealthAfter(sample, family, mutation);
          return mutation;
        }
        if (shouldRecordSuccess) {
          const mutation = recordProviderPoolHealthSuccess(runtime.providerPoolHealthRuntime, {
            ...target,
            healthContext: lease.healthContext,
            probeToken: lease.healthProbeToken,
          });
          writeProviderPoolAttemptHealthAfter(sample, "success", mutation);
          return mutation;
        }
        writeProviderPoolAttemptHealthAfter(sample, "no_change");
      } catch {
        writeProviderPoolAttemptHealthAfter(sample, "record_failed");
        logRecordFailure("response");
      }
      return null;
    },
    recordTransportFailure() {
      if (settled) return null;
      settled = true;
      try {
        const mutation = recordProviderPoolHealthFailure(runtime.providerPoolHealthRuntime, {
          ...target,
          gatewayRequestId: requestTracking.gateway_request_id,
          family: "transport",
          probeToken: lease.healthProbeToken,
        });
        writeProviderPoolAttemptHealthAfter(sample, "transport_failure", mutation);
        return mutation;
      } catch {
        writeProviderPoolAttemptHealthAfter(sample, "record_failed");
        logRecordFailure("transport");
        return null;
      }
    },
  };
}

/** 将规则 tier 收敛为管理 API 的稳定五值合同。 */
function normalizeProviderRuleTier(value) {
  return value === "exclusive" ||
      value === "preferred" ||
      value === "fallback" ||
      value === "affinity"
    ? value
    : "default";
}

/** 将本次不可变 provider lease 事实写入 attempt 样本。 */
function applyProviderPoolLeaseToReasoningSample(sample, lease, options = {}) {
  if (!sample || !lease) return;
  const providerRuleTier = normalizeProviderRuleTier(lease.providerRuleTier);
  const hasProviderRule = providerRuleTier === "exclusive" ||
    providerRuleTier === "preferred" ||
    providerRuleTier === "fallback";
  sample.provider_id = lease.providerId;
  sample.account_id = lease.accountId;
  sample.route_id = lease.routeId || null;
  sample.provider_rule_id = hasProviderRule
    ? normalizeNonEmptyString(lease.providerRuleId)
    : null;
  sample.provider_rule_mode = hasProviderRule
    ? normalizeNonEmptyString(lease.providerRuleMode)
    : null;
  sample.provider_rule_tier = providerRuleTier;
  sample.config_revision = lease.configRevision;
  sample.requested_model = normalizeNonEmptyString(options.requestedModel);
  sample.routed_model = normalizeNonEmptyString(lease.routedModel);
  sample.selection_mode = normalizeNonEmptyString(lease.selectionMode);
  sample.selection_reason =
    normalizeNonEmptyString(options.selectionReason) || sample.selection_mode;
  sample.switch_index = Number.isSafeInteger(options.switchIndex) ? options.switchIndex : 0;
  sample.health_before = {
    reason: normalizeNonEmptyString(lease.healthReasonBefore),
    recovery_factor_bps: Number.isSafeInteger(lease.healthRecoveryFactorBps)
      ? lease.healthRecoveryFactorBps
      : null,
    effective_concurrency: Number.isSafeInteger(lease.healthEffectiveConcurrency)
      ? lease.healthEffectiveConcurrency
      : null,
  };
  sample.half_open_probe = lease.healthHalfOpenProbe === true;
  sample.lease_acquired_at_ms = Number.isFinite(lease.acquiredAtMs)
    ? lease.acquiredAtMs
    : null;
}

function getCurrentProviderPoolRuntime(runtime) {
  const providerPool = runtime.config?.provider_pool;
  if (!providerPool?.enabled) {
    if (runtime.providerPoolRuntime) {
      retireProviderPoolRuntime(runtime.providerPoolRuntime, "provider_pool_disabled");
      runtime.providerPoolRuntime = null;
    }
    return null;
  }
  const configRevision = normalizeConfigRevision(runtime.config?.config_revision);
  if (
    !runtime.providerPoolRuntime ||
    runtime.providerPoolRuntime.config !== providerPool ||
    runtime.providerPoolRuntime.configRevision !== configRevision
  ) {
    const previousProviderPoolRuntime = runtime.providerPoolRuntime;
    if (previousProviderPoolRuntime) {
      retireProviderPoolRuntime(previousProviderPoolRuntime, "runtime_replaced");
    }
    runtime.providerPoolRuntime = createProviderPoolRuntime(providerPool, {
      configRevision,
      sharedState: runtime.providerPoolSharedState,
      healthHooks: buildProviderPoolHealthHooks(runtime),
      previousRuntime: previousProviderPoolRuntime,
    });
  }
  return runtime.providerPoolRuntime;
}

function getInitialUpstreamBaseUrl(config) {
  if (!config.provider_pool?.enabled) {
    return config.upstream_base_url;
  }
  const firstEnabledProvider = config.provider_pool.providers.find(
    (provider) => provider.enabled !== false,
  );
  return firstEnabledProvider?.base_url || config.upstream_base_url;
}

function buildProviderPoolAttemptBody(sourceBody, sourceJson, routedModel) {
  if (!sourceJson || typeof sourceJson !== "object" || Array.isArray(sourceJson)) {
    return Buffer.from(sourceBody);
  }
  const attemptJson = cloneJsonValue(sourceJson);
  if (typeof routedModel === "string" && routedModel.length > 0) {
    attemptJson.model = routedModel;
  }
  return Buffer.from(JSON.stringify(attemptJson), "utf8");
}

function isProviderPoolAffinityEnabled(config, pathname) {
  return Boolean(
    config.provider_pool?.enabled &&
    config.provider_pool?.stateful_affinity?.enabled &&
    isResponsesPath(pathname),
  );
}

function resolveCurrentProviderPoolAffinityConstraint(providerPoolRuntime, binding) {
  if (!providerPoolRuntime || !binding) return null;
  const provider = providerPoolRuntime.providerById.get(binding.providerId);
  const account = provider?.accountById.get(binding.accountId);
  if (
    !provider ||
    !account ||
    provider.config.enabled === false ||
    account.config.enabled === false ||
    provider.config.base_url !== binding.providerEndpointIdentity ||
    (provider.config.state_namespace || provider.id) !== binding.stateNamespace ||
    (account.config.state_scope_id || account.id) !== binding.accountStateScopeId ||
    account.runtimeIdentity !== binding.configIdentity
  ) {
    return null;
  }
  return Object.freeze({
    providerId: binding.providerId,
    providerEndpointIdentity: binding.providerEndpointIdentity,
    providerRuntimeIdentity: provider.runtimeIdentity,
    accountId: binding.accountId,
    accountStateScopeId: binding.accountStateScopeId,
    accountRuntimeIdentity: account.runtimeIdentity,
    routedModel: binding.routedModel,
    routeId: binding.routeId || null,
    stateNamespace: binding.stateNamespace,
    configIdentity: binding.configIdentity,
  });
}

function buildProviderPoolAffinityBindingIdentity(lease) {
  if (
    !lease ||
    typeof lease.routedModel !== "string" ||
    lease.routedModel.length === 0
  ) {
    return null;
  }
  return Object.freeze({
    providerId: lease.providerId,
    providerEndpointIdentity: lease.providerConfig.base_url,
    accountId: lease.accountId,
    accountStateScopeId:
      lease.accountConfig.state_scope_id || lease.accountId,
    routedModel: lease.routedModel,
    routeId: lease.routeId || null,
    stateNamespace:
      lease.providerConfig.state_namespace || lease.providerId,
    configIdentity: lease.accountRuntimeIdentity,
  });
}

function isProviderPoolAffinityStateNotFound(providerConfig, payload) {
  const envelope = extractProviderPoolErrorEnvelope(payload);
  const codes = providerConfig?.responses_state_not_found_codes || [];
  return Boolean(
    envelope &&
    typeof envelope.code === "string" &&
    envelope.param === "previous_response_id" &&
    codes.includes(envelope.code),
  );
}

/**
 * 生成 Responses discovery 的状态域键；credential/runtime identity 不属于上游状态域。
 */
function buildProviderPoolAffinityScopeKey(candidate) {
  if (!candidate) return null;
  return JSON.stringify([
    candidate.stateNamespace,
    candidate.providerEndpointIdentity,
    candidate.accountStateScopeId,
    candidate.routedModel,
  ]);
}

/**
 * 按当前 runtime 重新冻结 discovery 候选，同时保留已明确拒绝 previous_response_id 的状态域。
 */
function refreshProviderPoolAffinityDiscoveryContext(context, poolRuntime, requestTask) {
  if (context?.mode !== "discover") return context;
  const sourceCandidates = listProviderPoolAffinityCandidates(poolRuntime, requestTask);
  const rejectedStateScopeKeys = context.rejectedStateScopeKeys instanceof Set
    ? context.rejectedStateScopeKeys
    : new Set();
  const candidates = sourceCandidates.filter((candidate) =>
    !rejectedStateScopeKeys.has(buildProviderPoolAffinityScopeKey(candidate))
  );
  context.candidateRuntime = poolRuntime;
  context.sourceCandidateCount = sourceCandidates.length;
  context.rejectedStateScopeKeys = rejectedStateScopeKeys;
  context.candidates = Object.freeze(candidates);
  context.candidateIndex = 0;
  context.constraint = null;
  return context;
}

/**
 * 创建只在本次请求内存活的 Responses affinity discovery 上下文。
 */
function createProviderPoolAffinityDiscoveryContext(poolRuntime, requestTask, options) {
  const context = {
    mode: "discover",
    previousResponseId: options.previousResponseId,
    binding: options.binding || null,
    staleBinding: options.staleBinding || null,
    constraint: null,
    candidateRuntime: null,
    sourceCandidateCount: 0,
    candidates: Object.freeze([]),
    candidateIndex: 0,
    rejectedStateScopeKeys: options.rejectedStateScopeKeys instanceof Set
      ? options.rejectedStateScopeKeys
      : new Set(),
  };
  return refreshProviderPoolAffinityDiscoveryContext(context, poolRuntime, requestTask);
}

function commitProviderPoolAffinitySuccess(runtime, context, lease, responseId) {
  if (!context || !lease || typeof responseId !== "string" || responseId.length === 0) {
    return false;
  }
  const binding = buildProviderPoolAffinityBindingIdentity(lease);
  if (!binding) return false;
  const currentConstraint = resolveCurrentProviderPoolAffinityConstraint(
    getCurrentProviderPoolRuntime(runtime),
    binding,
  );
  if (!currentConstraint) return false;
  try {
    let result;
    if (context.mode === "new") {
      result = runtime.providerPoolAffinityStore.bind(responseId, binding);
    } else if (
      (context.mode === "hit" || context.mode === "discover") &&
      typeof context.previousResponseId === "string" &&
      context.previousResponseId.length > 0
    ) {
      result =
        context.mode === "hit" && context.binding
          ? runtime.providerPoolAffinityStore.compareAndBindMany(
              [context.previousResponseId, responseId],
              binding,
              {
                expectedResponseId: context.previousResponseId,
                expectedBinding: context.binding,
              },
            )
          : context.mode === "discover" && context.staleBinding
          ? runtime.providerPoolAffinityStore.compareAndReplaceMany(
              [context.previousResponseId, responseId],
              binding,
              {
                expectedResponseId: context.previousResponseId,
                expectedBinding: context.staleBinding,
              },
            )
          : runtime.providerPoolAffinityStore.bindManyAtomic(
              [context.previousResponseId, responseId],
              binding,
            );
    } else {
      return false;
    }
    return result?.ok === true;
  } catch {
    try {
      runtime.logger("[provider-pool-affinity] phase=bind code=bind_failed");
    } catch {
      // affinity 写入失败不能覆盖已经成功的上游响应。
    }
    return false;
  }
}

function applyProviderPoolCredential(headers, accountConfig) {
  for (const headerName of [
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "cookie",
  ]) {
    headers.delete(headerName);
  }
  const apiKey = accountConfig?.credential?.api_key;
  if (typeof apiKey !== "string" || apiKey.length === 0) {
    throw createProviderPoolDispatchError(
      "selected provider account has no configured credential",
      "provider_pool_credential_unavailable",
    );
  }
  headers.set("authorization", `Bearer ${apiKey}`);
}

/** 选择既不含完整 key、也不含其首字节的标记，避免 marker 重新泄漏 key 或其 EOF 前缀。 */
function selectProviderCredentialRedaction(secret) {
  const needle = Buffer.from(secret, "utf8");
  for (const text of PROVIDER_CREDENTIAL_REDACTION_TEXT_CANDIDATES) {
    const bytes = Buffer.from(text, "utf8");
    if (!bytes.includes(needle[0]) && bytes.indexOf(needle) < 0) {
      return { text, bytes };
    }
  }
  throw new Error("无法为 provider credential 选择安全脱敏标记");
}

/** 构建字节模式的 KMP 前缀表，用于保留跨 chunk 的最短必要匹配状态。 */
function buildExactByteSequencePrefixTable(needle) {
  const prefixTable = new Uint32Array(needle.length);
  let prefixLength = 0;
  let index = 1;
  while (index < needle.length) {
    if (needle[index] === needle[prefixLength]) {
      prefixLength += 1;
      prefixTable[index] = prefixLength;
      index += 1;
    } else if (prefixLength > 0) {
      prefixLength = prefixTable[prefixLength - 1];
    } else {
      index += 1;
    }
  }
  return prefixTable;
}

/** 返回 source 尾部仍可能在后续 chunk 中组成完整 needle 的字节数。 */
function findExactByteSequencePendingLength(source, needle, prefixTable) {
  let matchedLength = 0;
  for (const byte of source) {
    while (matchedLength > 0 && byte !== needle[matchedLength]) {
      matchedLength = prefixTable[matchedLength - 1];
    }
    if (byte === needle[matchedLength]) {
      matchedLength += 1;
    }
    if (matchedLength === needle.length) {
      matchedLength = prefixTable[matchedLength - 1];
    }
  }
  return matchedLength;
}

function replaceExactByteSequenceOnce(source, needle, replacement) {
  const output = [];
  let offset = 0;
  while (offset <= source.length - needle.length) {
    const matchIndex = source.indexOf(needle, offset);
    if (matchIndex < 0) break;
    if (matchIndex > offset) output.push(source.subarray(offset, matchIndex));
    output.push(replacement);
    offset = matchIndex + needle.length;
  }
  if (output.length === 0) return source;
  if (offset < source.length) output.push(source.subarray(offset));
  return Buffer.concat(output);
}

/** 删除替换边界新合成的完整 key；只有确实发生碰撞时才分配匹配状态。 */
function removeExactByteSequenceOccurrences(source, needle, prefixTable) {
  if (source.indexOf(needle) < 0) return source;
  const output = Buffer.allocUnsafe(source.length);
  const matchedLengths = new Uint16Array(source.length);
  let outputLength = 0;
  let matchedLength = 0;
  for (const byte of source) {
    while (matchedLength > 0 && byte !== needle[matchedLength]) {
      matchedLength = prefixTable[matchedLength - 1];
    }
    if (byte === needle[matchedLength]) matchedLength += 1;
    output[outputLength] = byte;
    matchedLengths[outputLength] = matchedLength;
    outputLength += 1;
    if (matchedLength === needle.length) {
      outputLength -= needle.length;
      matchedLength = outputLength > 0 ? matchedLengths[outputLength - 1] : 0;
    }
  }
  return Buffer.from(output.subarray(0, outputLength));
}

function redactProviderCredentialChunk(combined, needle, replacement, prefixTable) {
  const replaced = replaceExactByteSequenceOnce(combined, needle, replacement);
  const redacted = removeExactByteSequenceOccurrences(replaced, needle, prefixTable);
  const pendingLength = findExactByteSequencePendingLength(
    redacted,
    needle,
    prefixTable,
  );
  const emitEnd = redacted.length - pendingLength;
  return {
    output: Buffer.from(redacted.subarray(0, emitEnd)),
    pending: Buffer.from(redacted.subarray(emitEnd)),
  };
}

/**
 * 精确替换跨 chunk 的 provider credential；EOF 的未完成前缀按敏感内容替换。
 */
function createProviderCredentialRedactionStream(sourceBody, secret, replacement) {
  const needle = Buffer.from(secret, "utf8");
  const prefixTable = buildExactByteSequencePrefixTable(needle);
  const reader = sourceBody.getReader();
  let pending = Buffer.alloc(0);
  let terminalError = null;
  const consumeTerminalPending = () => {
    if (pending.length === 0) return Buffer.alloc(0);
    pending = Buffer.alloc(0);
    return replacement;
  };
  return new ReadableStream({
    async pull(controller) {
      if (terminalError) {
        const error = terminalError;
        terminalError = null;
        controller.error(error);
        return;
      }
      while (true) {
        let result;
        try {
          result = await reader.read();
        } catch (error) {
          const finalChunk = consumeTerminalPending();
          await settleUpstreamStreamReaderCancel(reader);
          if (finalChunk.length > 0) {
            terminalError = error;
            controller.enqueue(finalChunk);
            return;
          }
          controller.error(error);
          return;
        }
        if (result.done) {
          const finalChunk = consumeTerminalPending();
          if (finalChunk.length > 0) controller.enqueue(finalChunk);
          controller.close();
          return;
        }
        const chunk = Buffer.from(result.value);
        const combined = pending.length > 0
          ? Buffer.concat([pending, chunk], pending.length + chunk.length)
          : chunk;
        const redacted = redactProviderCredentialChunk(
          combined,
          needle,
          replacement,
          prefixTable,
        );
        pending = redacted.pending;
        if (redacted.output.length > 0) {
          controller.enqueue(redacted.output);
          return;
        }
      }
    },
    async cancel(reason) {
      pending = Buffer.alloc(0);
      terminalError = null;
      await reader.cancel(reason).catch(() => {});
    },
  });
}

function redactProviderCredentialText(value, secret, replacementText) {
  if (typeof value !== "string" || value.length === 0) return value;
  let redacted = value.split(secret).join(replacementText);
  while (redacted.includes(secret)) {
    redacted = redacted.split(secret).join("");
  }
  return redacted;
}

/**
 * Pool 响应在进入任何解析、观测或客户端写出前完成 credential 脱敏。
 */
async function redactProviderPoolUpstreamResponse(response, accountConfig) {
  if (response.status === 206) {
    await response.body?.cancel().catch(() => {});
    throw createProviderPoolDispatchError(
      "provider pool upstream partial content is unsupported",
      "provider_pool_partial_content_unsupported",
      502,
    );
  }
  const secret = accountConfig?.credential?.api_key;
  if (typeof secret !== "string" || secret.length === 0) return response;
  const replacement = selectProviderCredentialRedaction(secret);
  const headers = new Headers();
  for (const [name, value] of response.headers.entries()) {
    if (PROVIDER_CREDENTIAL_REDACTION_INVALIDATED_HEADERS.has(name.toLowerCase())) continue;
    headers.append(name, redactProviderCredentialText(value, secret, replacement.text));
  }
  const body = response.body
    ? createProviderCredentialRedactionStream(response.body, secret, replacement.bytes)
    : null;
  return new Response(body, {
    status: response.status,
    statusText: redactProviderCredentialText(response.statusText, secret, replacement.text),
    headers,
  });
}

function isProviderPoolSwitchableResponse(status, payload, upstreamPolicy) {
  const family = classifyProviderPoolHealthFailure(status, payload, upstreamPolicy);
  return (
    status === 408 ||
    status === 425 ||
    family === "auth" ||
    family === "http_429" ||
    family === "model_error" ||
    family === "capacity" ||
    family === "http_5xx"
  );
}

function cloneHeadersForUpstream(headers) {
  const outgoing = new Headers();
  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) {
      continue;
    }
    const lowerKey = key.toLowerCase();
    if (
      lowerKey === "host" ||
      lowerKey === "content-length" ||
      lowerKey === "connection" ||
      lowerKey === "transfer-encoding"
    ) {
      continue;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        outgoing.append(key, item);
      }
    } else {
      outgoing.set(key, value);
    }
  }
  return outgoing;
}

function copyHeadersToClient(sourceHeaders, target, { stripSetCookie = false } = {}) {
  for (const [key, value] of sourceHeaders.entries()) {
    const lowerKey = key.toLowerCase();
    if (
      lowerKey === "content-length" ||
      lowerKey === "transfer-encoding" ||
      lowerKey === "content-encoding" ||
      lowerKey === "connection" ||
      (stripSetCookie && lowerKey === "set-cookie")
    ) {
      continue;
    }
    target.setHeader(key, value);
  }
}

function createRequestBodyLimitExceededError(limitBytes) {
  const error = new Error(`请求体超过限制: ${limitBytes} bytes`);
  error.code = "request_body_limit_exceeded";
  error.statusCode = 413;
  error.errorType = "gateway_rejection";
  error.logCategory = "gateway-reject";
  return error;
}

async function readRequestBody(req, limitBytes) {
  const chunks = [];
  let total = 0;
  try {
    for await (const chunk of req) {
      total += chunk.length;
      if (total > limitBytes) {
        throw createRequestBodyLimitExceededError(limitBytes);
      }
      chunks.push(chunk);
    }
  } catch (error) {
    if (error && typeof error === "object") {
      error.requestBodyBytesRead = total;
    }
    throw error;
  }
  return Buffer.concat(chunks);
}

function normalizeRequestLinkLimit(value) {
  const normalized = `${value ?? ""}`.trim();
  if (!/^-?\d+$/.test(normalized)) {
    return REQUEST_LINK_ENTRY_LIMIT;
  }
  const parsed = Number(normalized);
  if (!Number.isInteger(parsed)) {
    return REQUEST_LINK_ENTRY_LIMIT;
  }
  return Math.min(REQUEST_LINK_ENTRY_LIMIT, Math.max(1, parsed));
}

function normalizeRequestLinkQueueOffset(value) {
  const normalized = `${value ?? ""}`.trim();
  if (!/^\d+$/.test(normalized)) {
    return 0;
  }
  const parsed = Number(normalized);
  return Number.isSafeInteger(parsed) ? parsed : 0;
}

function normalizeRequestLinkQueueLimit(value) {
  const normalized = `${value ?? ""}`.trim();
  if (!/^\d+$/.test(normalized)) {
    return REQUEST_LINK_ENTRY_LIMIT;
  }
  const parsed = Number(normalized);
  if (!Number.isSafeInteger(parsed)) {
    return REQUEST_LINK_ENTRY_LIMIT;
  }
  return Math.min(REQUEST_LINK_ENTRY_LIMIT, Math.max(1, parsed));
}

// 同时识别 snake_case、kebab-case、camelCase 和常见无分隔符敏感参数名。
function isSensitiveQueryParamName(value) {
  const normalized = `${value ?? ""}`
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .toLowerCase();
  const tokens = normalized.split(/[^a-z0-9]+/).filter(Boolean);
  if (tokens.some((token) => SENSITIVE_QUERY_PARAM_TOKENS.has(token))) {
    return true;
  }
  const collapsed = tokens.join("");
  return (
    collapsed.includes("apikey") ||
    collapsed.includes("accesstoken") ||
    collapsed.includes("authtoken") ||
    collapsed.endsWith("secret") ||
    collapsed.endsWith("signature") ||
    collapsed.endsWith("token") ||
    collapsed.endsWith("sig")
  );
}

function sanitizeRequestLinkUrl(value) {
  try {
    const requestUrl = new URL(`${value || ""}`);
    requestUrl.username = "";
    requestUrl.password = "";
    requestUrl.hash = "";
    const queryParamNames = [...new Set(requestUrl.searchParams.keys())];
    for (const name of queryParamNames) {
      if (isSensitiveQueryParamName(name)) {
        requestUrl.searchParams.set(name, "REDACTED");
      }
    }
    return requestUrl.toString();
  } catch {
    return null;
  }
}

function normalizeRequestLinkContentType(value) {
  const normalized = Array.isArray(value) ? value.join(", ") : `${value ?? ""}`;
  return normalizeNonEmptyString(normalized)?.slice(0, 160) || null;
}

function truncateRequestLinkContentText(value) {
  const buffer = Buffer.from(`${value ?? ""}`, "utf8");
  if (buffer.length <= REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES) {
    return { text: buffer.toString("utf8"), truncated: false };
  }
  let end = REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES;
  while (end > 0 && (buffer[end] & 0xc0) === 0x80) {
    end -= 1;
  }
  return {
    text: buffer.subarray(0, end).toString("utf8"),
    truncated: true,
  };
}

function isRequestLinkTextContent(contentType, buffer) {
  const normalized = `${contentType || ""}`.toLowerCase();
  if (
    normalized.startsWith("text/") ||
    normalized.includes("json") ||
    normalized.includes("xml") ||
    normalized.includes("javascript") ||
    normalized.includes("x-www-form-urlencoded") ||
    normalized.includes("event-stream")
  ) {
    return true;
  }
  if (buffer.length === 0) {
    return true;
  }
  const sample = buffer.subarray(0, Math.min(buffer.length, 4096));
  let suspiciousControlBytes = 0;
  for (const byte of sample) {
    if (byte === 0) {
      return false;
    }
    if (byte < 9 || (byte > 13 && byte < 32)) {
      suspiciousControlBytes += 1;
    }
  }
  return suspiciousControlBytes / sample.length < 0.02;
}

function buildRequestLinkContentPreview(
  capturedBuffer,
  { contentType = null, totalBytes = null, complete = false } = {},
) {
  const buffer = Buffer.isBuffer(capturedBuffer)
    ? capturedBuffer
    : Buffer.from(capturedBuffer || "");
  const normalizedTotalBytes = Number.isInteger(totalBytes) && totalBytes >= 0
    ? totalBytes
    : buffer.length;
  const normalizedContentType = normalizeRequestLinkContentType(contentType);
  let truncated = normalizedTotalBytes > buffer.length;
  let binary = false;
  let text = "";

  if (!isRequestLinkTextContent(normalizedContentType, buffer)) {
    binary = true;
    text = "[二进制内容未展示]";
  } else {
    const parsed = !truncated && `${normalizedContentType || ""}`.toLowerCase().includes("json")
      ? parseJsonSafely(buffer)
      : null;
    if (parsed && typeof parsed === "object") {
      text = JSON.stringify(parsed, null, 2);
    } else {
      text = buffer.toString("utf8");
    }
    const limitedText = truncateRequestLinkContentText(text);
    text = limitedText.text;
    truncated = truncated || limitedText.truncated;
  }

  return {
    content_type: normalizedContentType,
    text,
    byte_length: normalizedTotalBytes,
    captured_bytes: buffer.length,
    truncated,
    complete: Boolean(complete),
    redacted: false,
    binary,
  };
}

function cloneRequestLinkContentPreview(value) {
  if (!value || typeof value !== "object") {
    return null;
  }
  return {
    content_type: normalizeRequestLinkContentType(value.content_type),
    text: typeof value.text === "string" ? value.text : "",
    byte_length: Number.isInteger(value.byte_length) ? value.byte_length : null,
    captured_bytes: Number.isInteger(value.captured_bytes) ? value.captured_bytes : null,
    truncated: Boolean(value.truncated),
    complete: Boolean(value.complete),
    redacted: Boolean(value.redacted),
    binary: Boolean(value.binary),
  };
}

function captureRequestLinkRequestContent(entry, bodyBuffer, contentType) {
  if (!entry || !Buffer.isBuffer(bodyBuffer)) {
    return;
  }
  const captured = bodyBuffer.subarray(
    0,
    Math.min(bodyBuffer.length, REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES),
  );
  entry._request_content = buildRequestLinkContentPreview(captured, {
    contentType,
    totalBytes: bodyBuffer.length,
    complete: true,
  });
}

function captureRequestLinkResponseChunk(state, value, encoding) {
  if (!state || value === null || value === undefined || typeof value === "function") {
    return;
  }
  let buffer = null;
  if (Buffer.isBuffer(value)) {
    buffer = value;
  } else if (typeof value === "string") {
    buffer = Buffer.from(value, typeof encoding === "string" ? encoding : "utf8");
  } else if (ArrayBuffer.isView(value)) {
    buffer = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  }
  if (!buffer) {
    return;
  }
  state.total_bytes += buffer.length;
  const remaining = REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES - state.captured_bytes;
  if (remaining <= 0) {
    return;
  }
  const captured = Buffer.from(buffer.subarray(0, remaining));
  state.chunks.push(captured);
  state.captured_bytes += captured.length;
}

function getRequestLinkContentTypeFromWriteHeadArguments(statusMessageOrHeaders, maybeHeaders) {
  const headers =
    statusMessageOrHeaders && typeof statusMessageOrHeaders === "object"
      ? statusMessageOrHeaders
      : maybeHeaders;
  if (Array.isArray(headers)) {
    for (let index = 0; index + 1 < headers.length; index += 2) {
      if (`${headers[index] || ""}`.trim().toLowerCase() === "content-type") {
        return normalizeRequestLinkContentType(headers[index + 1]);
      }
    }
    return null;
  }
  if (!headers || typeof headers !== "object") {
    return null;
  }
  for (const [key, value] of Object.entries(headers)) {
    if (`${key || ""}`.trim().toLowerCase() === "content-type") {
      return normalizeRequestLinkContentType(value);
    }
  }
  return null;
}

function buildRequestLinkResponseContentSnapshot(entry) {
  if (entry?._response_content) {
    return cloneRequestLinkContentPreview(entry._response_content);
  }
  const state = entry?._response_capture;
  if (!state || state.total_bytes === 0) {
    return null;
  }
  return buildRequestLinkContentPreview(
    Buffer.concat(state.chunks, state.captured_bytes),
    {
      contentType: state.content_type,
      totalBytes: state.total_bytes,
      complete: false,
    },
  );
}

function finalizeRequestLinkResponseCapture(entry, res, complete) {
  const state = entry?._response_capture;
  if (!state || state.finalized) {
    return;
  }
  state.finalized = true;
  state.content_type =
    normalizeRequestLinkContentType(res.getHeader("content-type")) || state.content_type;
  entry._response_content = buildRequestLinkContentPreview(
    Buffer.concat(state.chunks, state.captured_bytes),
    {
      contentType: state.content_type,
      totalBytes: state.total_bytes,
      complete,
    },
  );
  state.chunks.length = 0;
}

// 旁路观察 ServerResponse 的实际写出字节，确保详情展示的是客户端最终收到的内容。
function attachRequestLinkResponseCapture(entry, res) {
  if (!entry || !res || entry._response_capture) {
    return;
  }
  const state = {
    chunks: [],
    captured_bytes: 0,
    total_bytes: 0,
    content_type: null,
    finalized: false,
  };
  entry._response_capture = state;
  const originalWriteHead = res.writeHead;
  const originalWrite = res.write;
  const originalEnd = res.end;
  res.writeHead = function requestLinkCapturedWriteHead(
    statusCode,
    statusMessageOrHeaders,
    maybeHeaders,
  ) {
    const result = originalWriteHead.apply(this, arguments);
    state.content_type =
      normalizeRequestLinkContentType(this.getHeader("content-type")) ||
      getRequestLinkContentTypeFromWriteHeadArguments(statusMessageOrHeaders, maybeHeaders) ||
      state.content_type;
    return result;
  };
  res.write = function requestLinkCapturedWrite(chunk, encoding, callback) {
    state.content_type =
      normalizeRequestLinkContentType(this.getHeader("content-type")) || state.content_type;
    captureRequestLinkResponseChunk(state, chunk, encoding);
    return originalWrite.apply(this, arguments);
  };
  res.end = function requestLinkCapturedEnd(chunk, encoding, callback) {
    state.content_type =
      normalizeRequestLinkContentType(this.getHeader("content-type")) || state.content_type;
    captureRequestLinkResponseChunk(state, chunk, encoding);
    return originalEnd.apply(this, arguments);
  };
  res.once("finish", () => finalizeRequestLinkResponseCapture(entry, res, true));
  res.once("close", () => finalizeRequestLinkResponseCapture(entry, res, res.writableFinished));
}

function createEmptyRequestLinkTokenDetails() {
  return {
    input_tokens: null,
    cached_input_tokens: null,
    cache_creation_input_tokens: null,
    reasoning_tokens: null,
    output_tokens: null,
    total_tokens: null,
  };
}

function normalizeRequestLinkTokenValue(value) {
  return Number.isInteger(value) && value >= 0 ? value : null;
}

function normalizeRequestLinkMetric(value) {
  return Number.isFinite(value) ? value : null;
}

function sanitizeRequestLinkFailureIdentifier(value) {
  const normalized = normalizeNonEmptyString(value);
  return normalized && /^[a-z0-9._:-]+$/i.test(normalized)
    ? normalized.slice(0, 120)
    : null;
}

function sanitizeRequestLinkFailureSummary(value) {
  if (!value || typeof value !== "object") {
    return null;
  }
  const summary = {
    type: sanitizeRequestLinkFailureIdentifier(value.type),
    code: sanitizeRequestLinkFailureIdentifier(value.code),
  };
  return summary.type || summary.code ? summary : null;
}

function isRequestLinkIntermediateAction(value) {
  const action = normalizeNonEmptyString(value);
  return (
    action === "pending" ||
    action === "continuation_recovery" ||
    action === "internal_retry" ||
    Boolean(action?.endsWith("_internal_retry"))
  );
}

function isRequestLinkFailureAction(value) {
  const action = normalizeNonEmptyString(value);
  if (!action) {
    return false;
  }
  return (
    action === "request_rejected" ||
    action === "blocked" ||
    action === "gateway_error" ||
    action === "upstream_fetch_failed" ||
    action === "client_disconnected" ||
    action === "disconnect" ||
    action === "upstream_stream_terminated" ||
    action === "response_inspection_limit_exceeded" ||
    action === "response_inspection_limit_disconnected_after_forward" ||
    action === "timeout_disconnected_after_forward" ||
    action === "capacity_passed_through" ||
    action === "error_message_passed_through" ||
    action.endsWith("_returned_502")
  );
}

function refreshRequestLinkInterceptStatus(entry) {
  if (entry.status === "queued" || entry.status === "preparing" || entry.status === "running") {
    entry.intercept_status = entry.intercepted ? "intercepted" : "pending";
    return;
  }
  const clientSucceeded =
    Number.isInteger(entry.client_http_status) &&
    entry.client_http_status >= 200 &&
    entry.client_http_status < 400;
  if (
    entry.status === "completed" &&
    clientSucceeded &&
    entry.intercepted &&
    entry.final_intercepted === false
  ) {
    entry.intercept_status = "recovered";
    return;
  }
  entry.intercept_status = entry.intercepted ? "intercepted" : "not_intercepted";
}

function buildRequestLinkProviderPoolHealthSnapshot(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  return {
    outcome: normalizeNonEmptyString(value.outcome),
    family: normalizeNonEmptyString(value.family),
    reason: normalizeNonEmptyString(value.reason),
    recovery_factor_bps: Number.isSafeInteger(value.recovery_factor_bps)
      ? value.recovery_factor_bps
      : null,
    effective_concurrency: Number.isSafeInteger(value.effective_concurrency)
      ? value.effective_concurrency
      : null,
    ignored: value.ignored === true,
    duplicate: value.duplicate === true,
    provider_cooldown_activated: value.provider_cooldown_activated === true,
    applied_probe_claims: Number.isSafeInteger(value.applied_probe_claims)
      ? value.applied_probe_claims
      : null,
    recovery_advanced: Number.isSafeInteger(value.recovery_advanced)
      ? value.recovery_advanced
      : null,
  };
}

function buildRequestLinkAttemptProviderPoolTelemetry(sample) {
  const observedModels = Array.isArray(sample?.observed_models)
    ? sample.observed_models
        .map((value) => normalizeNonEmptyString(value))
        .filter(Boolean)
        .slice(0, 16)
    : [];
  const hasProviderPoolLease = Boolean(normalizeNonEmptyString(sample?.provider_id));
  const providerRuleTier = normalizeProviderRuleTier(sample?.provider_rule_tier);
  const hasProviderRule = providerRuleTier === "exclusive" ||
    providerRuleTier === "preferred" ||
    providerRuleTier === "fallback";
  return {
    provider_id: normalizeNonEmptyString(sample?.provider_id),
    account_id: normalizeNonEmptyString(sample?.account_id),
    route_id: normalizeNonEmptyString(sample?.route_id),
    provider_rule_id: hasProviderRule
      ? normalizeNonEmptyString(sample?.provider_rule_id)
      : null,
    provider_rule_mode: hasProviderRule
      ? normalizeNonEmptyString(sample?.provider_rule_mode)
      : null,
    provider_rule_tier: providerRuleTier,
    config_revision: Number.isSafeInteger(sample?.config_revision)
      ? sample.config_revision
      : null,
    requested_model:
      normalizeNonEmptyString(sample?.requested_model) ||
      normalizeNonEmptyString(sample?.request_model),
    routed_model: normalizeNonEmptyString(sample?.routed_model),
    observed_model:
      normalizeNonEmptyString(sample?.observed_model) || observedModels.at(-1) || null,
    observed_models: observedModels,
    selection_mode: normalizeNonEmptyString(sample?.selection_mode),
    selection_reason: normalizeNonEmptyString(sample?.selection_reason),
    switch_index: Number.isSafeInteger(sample?.switch_index) ? sample.switch_index : null,
    health_before: buildRequestLinkProviderPoolHealthSnapshot(sample?.health_before),
    health_after: buildRequestLinkProviderPoolHealthSnapshot(sample?.health_after),
    half_open_probe: hasProviderPoolLease ? sample?.half_open_probe === true : null,
    lease_acquired_at_ms: Number.isFinite(sample?.lease_acquired_at_ms)
      ? sample.lease_acquired_at_ms
      : null,
    lease_released_at_ms: Number.isFinite(sample?.lease_released_at_ms)
      ? sample.lease_released_at_ms
      : null,
    delivery_committed: Boolean(
      sample?.delivery_committed ||
      sample?.response_forwarding_started ||
      Number.isFinite(sample?.client_headers_sent_at_ms),
    ),
  };
}

function buildRequestLinkAttemptFromSample(sample) {
  const outputTokens = normalizeRequestLinkTokenValue(sample?.output_tokens);
  return {
    attempt_id: normalizeNonEmptyString(sample?.attempt_id),
    attempt_number: Number.isInteger(sample?.internal_retry_attempt_index)
      ? sample.internal_retry_attempt_index + 1
      : null,
    status: "completed",
    started_at: normalizeNonEmptyString(sample?.request_started_at),
    upstream_fetch_started_at: normalizeNonEmptyString(sample?.upstream_fetch_started_at),
    upstream_headers_at: normalizeNonEmptyString(sample?.upstream_headers_at),
    first_progress_at: normalizeNonEmptyString(sample?.first_progress_at),
    finished_at: normalizeNonEmptyString(sample?.request_finished_at),
    duration_ms: normalizeRequestLinkMetric(sample?.duration_total_ms),
    upstream_wait_ms: normalizeRequestLinkMetric(sample?.upstream_wait_ms),
    time_to_first_progress_ms: normalizeRequestLinkMetric(sample?.time_to_first_progress_ms),
    stream_duration_ms: normalizeRequestLinkMetric(sample?.stream_duration_ms),
    input_tokens: normalizeRequestLinkTokenValue(sample?.input_tokens),
    cached_input_tokens: normalizeRequestLinkTokenValue(sample?.cached_input_tokens),
    cache_creation_input_tokens: normalizeRequestLinkTokenValue(
      sample?.cache_creation_input_tokens,
    ),
    reasoning_tokens: normalizeRequestLinkTokenValue(sample?.reasoning_tokens),
    output_tokens: outputTokens,
    total_tokens: normalizeRequestLinkTokenValue(sample?.total_tokens),
    output_tps: outputTokens === null ? null : normalizeRequestLinkMetric(sample?.output_tps),
    visible_output_tps:
      outputTokens === null ? null : normalizeRequestLinkMetric(sample?.visible_output_tps),
    total_observed_tps:
      normalizeRequestLinkTokenValue(sample?.total_tokens) === null
        ? null
        : normalizeRequestLinkMetric(sample?.total_observed_tps),
    reasoning_adjusted_tps:
      outputTokens === null
        ? null
        : normalizeRequestLinkMetric(sample?.reasoning_adjusted_tps),
    matched_current_rule: Boolean(sample?.matched_current_rule),
    blocked_by_gateway: Boolean(sample?.blocked_by_gateway),
    intercept_exempt_reason: normalizeNonEmptyString(sample?.intercept_exempt_reason),
    policy_trigger: normalizeNonEmptyString(sample?.policy_trigger),
    policy_action: normalizeNonEmptyString(sample?.policy_action),
    retry_trigger: normalizeNonEmptyString(sample?.retry_trigger),
    retry_delay_ms: normalizeRequestLinkMetric(sample?.retry_delay_ms),
    timeout_phase: normalizeNonEmptyString(sample?.timeout_phase),
    timeout_limit_ms: normalizeRequestLinkMetric(sample?.timeout_limit_ms),
    upstream_http_status: Number.isInteger(sample?.upstream_http_status)
      ? sample.upstream_http_status
      : null,
    client_http_status: Number.isInteger(sample?.client_http_status)
      ? sample.client_http_status
      : null,
    final_action: normalizeNonEmptyString(sample?.final_action),
    failure_summary: sanitizeRequestLinkFailureSummary(sample?.failure_summary),
    request_model: normalizeNonEmptyString(sample?.request_model),
    upstream_model:
      normalizeNonEmptyString(sample?.final_response_model) ||
      normalizeNonEmptyString(sample?.stream_model) ||
      normalizeNonEmptyString(sample?.upstream_model),
    system_fingerprint: normalizeNonEmptyString(sample?.system_fingerprint),
    service_tier: normalizeNonEmptyString(sample?.service_tier),
    ...buildRequestLinkAttemptProviderPoolTelemetry(sample),
  };
}

function appendRequestLinkAttempt(entry, attempt) {
  entry.attempts.push(attempt);
  if (entry.attempts.length <= REQUEST_LINK_ATTEMPT_LIMIT) {
    return;
  }
  const removedCount = entry.attempts.length - REQUEST_LINK_ATTEMPT_LIMIT;
  entry.attempts.splice(0, removedCount);
  entry.attempts_truncated_count += removedCount;
}

function isRequestLinkActiveEntry(entry) {
  return entry?.status === "preparing" || entry?.status === "running";
}

function isRequestLinkNonterminalEntry(entry) {
  return entry?.status === "queued" || isRequestLinkActiveEntry(entry);
}

function isRequestLinkTerminalEntry(entry) {
  return entry?.status === "completed" || entry?.status === "failed";
}

function pruneRequestLinkTerminalEntries(monitor) {
  while (monitor.request_link_entries.length > REQUEST_LINK_ENTRY_LIMIT) {
    const completedEntryIndex = monitor.request_link_entries.findIndex(
      isRequestLinkTerminalEntry,
    );
    if (completedEntryIndex < 0) {
      return;
    }
    const [removedEntry] = monitor.request_link_entries.splice(completedEntryIndex, 1);
    if (
      removedEntry?.gateway_request_id &&
      monitor.request_link_entries_by_gateway_request_id.get(removedEntry.gateway_request_id) ===
        removedEntry
    ) {
      monitor.request_link_entries_by_gateway_request_id.delete(removedEntry.gateway_request_id);
    }
  }
}

function recordRequestLink(
  monitor,
  {
    method,
    url,
    gatewayRequestId = null,
    sessionId = null,
    turnId = null,
    pathname = null,
    startedAtMs = Date.now(),
  },
) {
  const sanitizedUrl = sanitizeRequestLinkUrl(url);
  if (!sanitizedUrl) {
    return null;
  }
  const normalizedStartedAtMs = Number.isFinite(startedAtMs) ? startedAtMs : Date.now();
  const startedAt = new Date(normalizedStartedAtMs).toISOString();
  const entry = {
    seq: monitor.next_request_link_seq,
    gateway_request_id: normalizeNonEmptyString(gatewayRequestId),
    session_id: normalizeCodexTurnIdentifier(sessionId),
    turn_id: normalizeCodexTurnIdentifier(turnId),
    at: startedAt,
    started_at: startedAt,
    updated_at: startedAt,
    completed_at: null,
    duration_ms: null,
    method: `${method || "GET"}`.trim().toUpperCase() || "GET",
    url: sanitizedUrl,
    path: normalizeNonEmptyString(pathname),
    status: "preparing",
    phase: "preparing",
    queued_at: null,
    queue_position: null,
    queue_wait_ms: null,
    execution_granted_at: null,
    queue_wait_duration_ms: null,
    request_kind: null,
    model: null,
    local_config_model: null,
    upstream_model: null,
    reasoning_effort: null,
    is_streaming: null,
    inspection_enabled: null,
    intercept_exempt_reason: null,
    body_bytes: null,
    attempt_count: 0,
    retry_count: 0,
    current_attempt_id: null,
    attempts_truncated_count: 0,
    intercepted: false,
    final_intercepted: null,
    matched_current_rule: false,
    final_matched_current_rule: null,
    intercept_status: "pending",
    token_details: createEmptyRequestLinkTokenDetails(),
    output_tps: null,
    visible_output_tps: null,
    reasoning_adjusted_tps: null,
    upstream_http_status: null,
    client_http_status: null,
    final_action: "pending",
    failure_summary: null,
    attempts: [],
    _request_content: null,
    _response_capture: null,
    _response_content: null,
    _started_at_ms: normalizedStartedAtMs,
    _accounted_attempt_ids: new Set(),
  };
  monitor.next_request_link_seq += 1;
  monitor.request_link_entries.push(entry);
  if (entry.gateway_request_id) {
    monitor.request_link_entries_by_gateway_request_id.set(entry.gateway_request_id, entry);
  }
  pruneRequestLinkTerminalEntries(monitor);
  return entry;
}

function updateRequestLinkRequestMetadata(entry, requestTracking, options = {}) {
  if (!entry) {
    return;
  }
  const requestJson = requestTracking?.requestJson;
  entry.session_id = normalizeCodexTurnIdentifier(requestTracking?.session_id) || entry.session_id;
  entry.turn_id = normalizeCodexTurnIdentifier(requestTracking?.turn_id) || entry.turn_id;
  entry.request_kind = requestTracking?.request_kind || entry.request_kind;
  entry.model = normalizeNonEmptyString(requestJson?.model) || entry.model;
  entry.local_config_model =
    normalizeNonEmptyString(requestTracking?.localConfigModel) || entry.local_config_model;
  entry.reasoning_effort =
    normalizeReasoningEffort(requestJson?.reasoning?.effort) || entry.reasoning_effort;
  if (requestJson && typeof requestJson === "object") {
    entry.is_streaming = Boolean(requestJson.stream);
  }
  if (typeof options.inspectionEnabled === "boolean") {
    entry.inspection_enabled = options.inspectionEnabled;
  }
  if (Number.isInteger(options.bodyBytes) && options.bodyBytes >= 0) {
    entry.body_bytes = options.bodyBytes;
  }
  entry.intercept_exempt_reason =
    normalizeNonEmptyString(requestTracking?.intercept_exempt_reason) ||
    entry.intercept_exempt_reason;
  entry.updated_at = new Date().toISOString();
}

function markRequestLinkQueued(entry, queuedAtMs = Date.now()) {
  if (!entry) {
    return;
  }
  const normalizedQueuedAtMs = Number.isFinite(queuedAtMs) ? queuedAtMs : Date.now();
  entry.status = "queued";
  entry.phase = "admission_queued";
  entry.queued_at = new Date(normalizedQueuedAtMs).toISOString();
  entry.queue_position = null;
  entry.queue_wait_ms = 0;
  entry.execution_granted_at = null;
  entry.queue_wait_duration_ms = null;
  entry.updated_at = entry.queued_at;
  entry._queued_at_ms = normalizedQueuedAtMs;
  refreshRequestLinkInterceptStatus(entry);
}

function markRequestLinkExecutionGranted(entry, grantedAtMs = Date.now()) {
  if (!entry) {
    return;
  }
  const normalizedGrantedAtMs = Number.isFinite(grantedAtMs) ? grantedAtMs : Date.now();
  if (Number.isFinite(entry._queued_at_ms)) {
    entry.queue_wait_duration_ms = Math.max(0, normalizedGrantedAtMs - entry._queued_at_ms);
    entry.queue_wait_ms = entry.queue_wait_duration_ms;
  }
  entry.status = "preparing";
  entry.phase = "preparing";
  entry.queue_position = null;
  entry.execution_granted_at = new Date(normalizedGrantedAtMs).toISOString();
  entry.updated_at = entry.execution_granted_at;
  refreshRequestLinkInterceptStatus(entry);
}

// phase 细分物理调度状态；status 保留原有兼容语义。
function markRequestLinkPhase(entry, phase, changedAtMs = Date.now()) {
  if (!entry || isRequestLinkTerminalEntry(entry)) return;
  const normalizedPhase = normalizeNonEmptyString(phase);
  if (!normalizedPhase) return;
  const normalizedChangedAtMs = Number.isFinite(changedAtMs) ? changedAtMs : Date.now();
  entry.phase = normalizedPhase;
  entry.updated_at = new Date(normalizedChangedAtMs).toISOString();
}

function syncRequestLinkAttemptProviderPoolTelemetry(requestTracking, sample) {
  const entry = requestTracking?.request_link_entry;
  const attemptId = normalizeNonEmptyString(sample?.attempt_id);
  if (!entry || !attemptId) return;
  const attempt = entry.attempts.find((candidate) => candidate.attempt_id === attemptId);
  if (!attempt) return;
  Object.assign(attempt, buildRequestLinkAttemptProviderPoolTelemetry(sample));
}

function finalizeQueuedRequestLink(monitor, entry, options = {}) {
  const canFinalizeBeforeAdmission =
    entry?.status === "queued" ||
    (entry?.status === "preparing" && entry.attempt_count === 0);
  if (!canFinalizeBeforeAdmission) {
    return;
  }
  const finishedAtMs = Number.isFinite(options.finishedAtMs) ? options.finishedAtMs : Date.now();
  if (Number.isFinite(entry._queued_at_ms)) {
    entry.queue_wait_duration_ms = Math.max(0, finishedAtMs - entry._queued_at_ms);
    entry.queue_wait_ms = entry.queue_wait_duration_ms;
  }
  entry.status = "failed";
  entry.phase = "failed";
  entry.queue_position = null;
  entry.completed_at = new Date(finishedAtMs).toISOString();
  entry.updated_at = entry.completed_at;
  entry.duration_ms = Math.max(0, finishedAtMs - entry._started_at_ms);
  entry.client_http_status = Number.isInteger(options.clientHttpStatus)
    ? options.clientHttpStatus
    : null;
  entry.final_action = normalizeNonEmptyString(options.finalAction) || "gateway_error";
  entry.failure_summary = sanitizeRequestLinkFailureSummary(options.failureSummary) || null;
  entry.current_attempt_id = null;
  entry.final_intercepted = false;
  entry.final_matched_current_rule = false;
  refreshRequestLinkInterceptStatus(entry);
  pruneRequestLinkTerminalEntries(monitor);
}

function markRequestLinkAttemptStarted(monitor, requestTracking, sample, startedAtMs) {
  const entry = requestTracking?.request_link_entry;
  if (
    !entry?.gateway_request_id ||
    monitor.request_link_entries_by_gateway_request_id.get(entry.gateway_request_id) !== entry
  ) {
    return;
  }
  const attemptId = normalizeNonEmptyString(sample?.attempt_id);
  if (!attemptId) {
    return;
  }
  const startedAt = new Date(Number.isFinite(startedAtMs) ? startedAtMs : Date.now()).toISOString();
  const existingAttempt = entry.attempts.find((attempt) => attempt.attempt_id === attemptId);
  if (!existingAttempt) {
    appendRequestLinkAttempt(entry, {
      ...buildRequestLinkAttemptFromSample(sample),
      status: "running",
      upstream_fetch_started_at: startedAt,
      finished_at: null,
      duration_ms: null,
      final_action: "pending",
      failure_summary: null,
    });
    entry.attempt_count += 1;
    entry.retry_count = Math.max(0, entry.attempt_count - 1);
  }
  entry.status = "running";
  entry.phase = "running";
  entry.current_attempt_id = attemptId;
  entry.updated_at = startedAt;
  entry.output_tps = null;
  entry.visible_output_tps = null;
  entry.reasoning_adjusted_tps = null;
  refreshRequestLinkInterceptStatus(entry);
}

function addRequestLinkTokenTotal(entry, field, value) {
  const normalizedValue = normalizeRequestLinkTokenValue(value);
  if (normalizedValue === null) {
    return;
  }
  entry.token_details[field] =
    normalizeRequestLinkTokenValue(entry.token_details[field]) === null
      ? normalizedValue
      : entry.token_details[field] + normalizedValue;
}

// 所有 attempt 都在 analytics 样本收口点合并，避免重试、超限与异常路径各自维护状态。
function syncRequestLinkFromReasoningSample(monitor, sample) {
  const gatewayRequestId = normalizeNonEmptyString(sample?.gateway_request_id);
  const entry = gatewayRequestId
    ? monitor.request_link_entries_by_gateway_request_id.get(gatewayRequestId)
    : null;
  if (!entry) {
    return;
  }

  entry.request_kind = sample.request_kind || entry.request_kind;
  entry.session_id = normalizeCodexTurnIdentifier(sample.session_id) || entry.session_id;
  entry.turn_id = normalizeCodexTurnIdentifier(sample.turn_id) || entry.turn_id;
  entry.model = normalizeNonEmptyString(sample.request_model) || entry.model;
  entry.local_config_model =
    normalizeNonEmptyString(sample.local_config_model) || entry.local_config_model;
  entry.reasoning_effort =
    normalizeReasoningEffort(sample.request_reasoning_effort) || entry.reasoning_effort;
  entry.is_streaming =
    typeof sample.is_streaming === "boolean" ? sample.is_streaming : entry.is_streaming;
  entry.intercept_exempt_reason =
    normalizeNonEmptyString(sample.intercept_exempt_reason) || entry.intercept_exempt_reason;
  if (Number.isInteger(sample?.request_summary?.body_bytes)) {
    entry.body_bytes = Math.max(0, sample.request_summary.body_bytes);
  }

  const attemptId = normalizeNonEmptyString(sample.attempt_id);
  const hasUpstreamAttempt = Number.isFinite(sample.upstream_fetch_started_at_ms);
  let attempt = attemptId
    ? entry.attempts.find((candidate) => candidate.attempt_id === attemptId)
    : null;
  if (hasUpstreamAttempt) {
    const completedAttempt = buildRequestLinkAttemptFromSample(sample);
    if (attempt) {
      Object.assign(attempt, completedAttempt);
    } else {
      appendRequestLinkAttempt(entry, completedAttempt);
      entry.attempt_count = Math.max(
        entry.attempt_count,
        Number.isInteger(completedAttempt.attempt_number)
          ? completedAttempt.attempt_number
          : entry.attempt_count + 1,
      );
      entry.retry_count = Math.max(0, entry.attempt_count - 1);
      attempt = completedAttempt;
    }

    if (attemptId && !entry._accounted_attempt_ids.has(attemptId)) {
      entry._accounted_attempt_ids.add(attemptId);
      addRequestLinkTokenTotal(entry, "input_tokens", sample.input_tokens);
      addRequestLinkTokenTotal(entry, "cached_input_tokens", sample.cached_input_tokens);
      addRequestLinkTokenTotal(
        entry,
        "cache_creation_input_tokens",
        sample.cache_creation_input_tokens,
      );
      addRequestLinkTokenTotal(entry, "reasoning_tokens", sample.reasoning_tokens);
      addRequestLinkTokenTotal(entry, "output_tokens", sample.output_tokens);
      addRequestLinkTokenTotal(entry, "total_tokens", sample.total_tokens);
    }
  }

  entry.intercepted = entry.intercepted || Boolean(sample.blocked_by_gateway);
  entry.matched_current_rule =
    entry.matched_current_rule || Boolean(sample.matched_current_rule);
  entry.upstream_http_status = Number.isInteger(sample.upstream_http_status)
    ? sample.upstream_http_status
    : null;
  entry.client_http_status = Number.isInteger(sample.client_http_status)
    ? sample.client_http_status
    : null;
  entry.final_action = normalizeNonEmptyString(sample.final_action) || entry.final_action;
  entry.upstream_model =
    normalizeNonEmptyString(sample.final_response_model) ||
    normalizeNonEmptyString(sample.stream_model) ||
    normalizeNonEmptyString(sample.upstream_model) ||
    entry.upstream_model;

  const outputTokens = normalizeRequestLinkTokenValue(sample.output_tokens);
  entry.output_tps =
    outputTokens === null ? null : normalizeRequestLinkMetric(sample.output_tps);
  entry.visible_output_tps =
    outputTokens === null ? null : normalizeRequestLinkMetric(sample.visible_output_tps);
  entry.reasoning_adjusted_tps =
    outputTokens === null ? null : normalizeRequestLinkMetric(sample.reasoning_adjusted_tps);

  const finishedAtMs = Number.isFinite(sample.request_finished_at_ms)
    ? sample.request_finished_at_ms
    : Date.now();
  entry.updated_at = new Date(finishedAtMs).toISOString();
  if (isRequestLinkIntermediateAction(sample.final_action)) {
    entry.status = "running";
    entry.final_intercepted = null;
    entry.final_matched_current_rule = null;
    entry.failure_summary = sanitizeRequestLinkFailureSummary(sample.failure_summary);
    refreshRequestLinkInterceptStatus(entry);
    return;
  }

  entry.final_intercepted = Boolean(sample.blocked_by_gateway);
  entry.final_matched_current_rule = Boolean(sample.matched_current_rule);
  const clientSucceeded =
    Number.isInteger(entry.client_http_status) &&
    entry.client_http_status >= 200 &&
    entry.client_http_status < 400;
  entry.status =
    isRequestLinkFailureAction(sample.final_action) || !clientSucceeded
      ? "failed"
      : "completed";
  entry.phase = entry.status;
  entry.completed_at = new Date(finishedAtMs).toISOString();
  entry.duration_ms = Math.max(0, finishedAtMs - entry._started_at_ms);
  entry.current_attempt_id = null;
  entry.failure_summary = sanitizeRequestLinkFailureSummary(sample.failure_summary);
  refreshRequestLinkInterceptStatus(entry);
  pruneRequestLinkTerminalEntries(monitor);
}

function buildRequestLinkSummary(entry) {
  return {
    seq: entry.seq,
    gateway_request_id: entry.gateway_request_id,
    session_id: entry.session_id,
    turn_id: entry.turn_id,
    at: entry.at,
    started_at: entry.started_at,
    updated_at: entry.updated_at,
    completed_at: entry.completed_at,
    duration_ms: entry.duration_ms,
    method: entry.method,
    url: entry.url,
    path: entry.path,
    status: entry.status,
    phase: entry.phase,
    queued_at: entry.queued_at,
    queue_position: entry.queue_position,
    queue_wait_ms: entry.queue_wait_ms,
    execution_granted_at: entry.execution_granted_at,
    queue_wait_duration_ms: entry.queue_wait_duration_ms,
    request_kind: entry.request_kind,
    model: entry.model,
    local_config_model: entry.local_config_model,
    upstream_model: entry.upstream_model,
    reasoning_effort: entry.reasoning_effort,
    is_streaming: entry.is_streaming,
    inspection_enabled: entry.inspection_enabled,
    intercept_exempt_reason: entry.intercept_exempt_reason,
    body_bytes: entry.body_bytes,
    attempt_count: entry.attempt_count,
    retry_count: entry.retry_count,
    current_attempt_id: entry.current_attempt_id,
    attempts_truncated_count: entry.attempts_truncated_count,
    intercepted: entry.intercepted,
    final_intercepted: entry.final_intercepted,
    matched_current_rule: entry.matched_current_rule,
    final_matched_current_rule: entry.final_matched_current_rule,
    intercept_status: entry.intercept_status,
    token_details: { ...entry.token_details },
    output_tps: entry.output_tps,
    visible_output_tps: entry.visible_output_tps,
    reasoning_adjusted_tps: entry.reasoning_adjusted_tps,
    upstream_http_status: entry.upstream_http_status,
    client_http_status: entry.client_http_status,
    final_action: entry.final_action,
  };
}

function buildRequestLinkDetail(entry, runtime = null) {
  refreshQueuedRequestLinkMetadata(runtime);
  return {
    ...buildRequestLinkSummary(entry),
    request_content: cloneRequestLinkContentPreview(entry._request_content),
    response_content: buildRequestLinkResponseContentSnapshot(entry),
    failure_summary: entry.failure_summary ? { ...entry.failure_summary } : null,
    attempts: entry.attempts.map((attempt) => ({
      ...attempt,
      failure_summary: attempt.failure_summary ? { ...attempt.failure_summary } : null,
    })),
  };
}

function buildQueuedRequestLinkSummary(entry, queuePosition, nowMs = Date.now()) {
  const summary = buildRequestLinkSummary(entry);
  const queuedAtMs = Number.isFinite(entry?._queued_at_ms) ? entry._queued_at_ms : nowMs;
  summary.queue_position = queuePosition;
  summary.queue_wait_ms = Math.max(0, nowMs - queuedAtMs);
  return summary;
}

// 排队位置与等待时长只在当前进程内有效，每次管理快照按 FIFO waiter 实时投影。
function refreshQueuedRequestLinkMetadata(runtime, nowMs = Date.now()) {
  const waiters = runtime?.requestConcurrency?.waiters;
  if (!Array.isArray(waiters)) {
    return;
  }
  for (const [index, ticket] of waiters.entries()) {
    const entry = ticket?.requestTracking?.request_link_entry;
    if (!entry || entry.status !== "queued") {
      continue;
    }
    const queuedAtMs = Number.isFinite(entry._queued_at_ms)
      ? entry._queued_at_ms
      : Number.isFinite(ticket?.queued_at_ms)
        ? ticket.queued_at_ms
        : nowMs;
    entry.queue_position = index + 1;
    entry.queue_wait_ms = Math.max(0, nowMs - queuedAtMs);
  }
}

function buildRequestLinksSnapshot(runtime, requestedLimit = null, queueOptions = {}) {
  const snapshotNowMs = Date.now();
  refreshQueuedRequestLinkMetadata(runtime, snapshotNowMs);
  const monitor = runtime.monitor;
  const limit = normalizeRequestLinkLimit(requestedLimit);
  const activeEntries = monitor.request_link_entries.filter(isRequestLinkActiveEntry);
  const selectedActiveEntries = activeEntries.slice(-limit);
  const remainingLimit = limit - selectedActiveEntries.length;
  const selectedCompletedEntries = remainingLimit > 0
    ? monitor.request_link_entries
        .filter(isRequestLinkTerminalEntry)
        .slice(-remainingLimit)
    : [];
  const selectedEntries = [...selectedActiveEntries, ...selectedCompletedEntries]
    .sort((left, right) => left.seq - right.seq);
  const queueOffset = normalizeRequestLinkQueueOffset(queueOptions.queueOffset);
  const queueLimit = normalizeRequestLinkQueueLimit(queueOptions.queueLimit);
  const queueTickets = Array.isArray(runtime.requestConcurrency?.waiters)
    ? runtime.requestConcurrency.waiters
    : [];
  const queuedEntries = queueTickets
    .map((ticket) => ticket?.requestTracking?.request_link_entry)
    .filter((entry) => entry?.status === "queued");
  const queueOmittedBefore = Math.min(queueOffset, queuedEntries.length);
  const queuedPage = queuedEntries.slice(queueOffset, queueOffset + queueLimit);
  const queueOmittedAfter = Math.max(
    0,
    queuedEntries.length - queueOmittedBefore - queuedPage.length,
  );
  const configuredLimit = normalizeMaxConcurrentRequests(
    runtime.config?.max_concurrent_requests,
    DEFAULT_CONFIG.max_concurrent_requests,
  );
  return {
    total_entries: monitor.request_link_entries.length,
    latest_seq: monitor.next_request_link_seq - 1,
    limit,
    max_limit: REQUEST_LINK_ENTRY_LIMIT,
    active_count: Number.isSafeInteger(runtime.requestConcurrency?.active_count)
      ? runtime.requestConcurrency.active_count
      : activeEntries.length,
    active_omitted_count: Math.max(0, activeEntries.length - selectedActiveEntries.length),
    queued_count: queuedEntries.length,
    concurrency_limit_enabled:
      runtime.config?.max_concurrent_requests_enabled === true,
    concurrency_limit: configuredLimit,
    queued_entries: queuedPage.map((entry, index) =>
      buildQueuedRequestLinkSummary(entry, queueOffset + index + 1, snapshotNowMs),
    ),
    queue_offset: queueOffset,
    queue_limit: queueLimit,
    queue_omitted_before: queueOmittedBefore,
    queue_omitted_after: queueOmittedAfter,
    entries: selectedEntries.map(buildRequestLinkSummary),
  };
}

function createRequestConcurrencyState() {
  return {
    active_count: 0,
    waiters: [],
    next_ticket_id: 1,
    draining: false,
    shutting_down: false,
  };
}

function getRequestConcurrencyState(runtime) {
  if (!runtime.requestConcurrency) {
    runtime.requestConcurrency = createRequestConcurrencyState();
  }
  return runtime.requestConcurrency;
}

function isQueuedProxyClientDisconnected(ticket) {
  return Boolean(
    ticket?.requestTracking?.client_disconnect_signal?.aborted ||
      ticket?.req?.aborted ||
      ticket?.res?.destroyed,
  );
}

function finalizeQueuedProxyAdmission(runtime, requestTracking, res, reason) {
  const queueFull = reason === "gateway_queue_full";
  const clientDisconnected =
    reason === "client_disconnected" ||
    requestTracking?.client_disconnect_signal?.aborted ||
    requestTracking?.req?.aborted ||
    res?.destroyed;
  const finalAction = clientDisconnected
    ? "client_disconnected"
    : queueFull
      ? "gateway_queue_full"
      : "gateway_shutting_down";
  const clientHttpStatus = clientDisconnected ? null : 503;
  finalizeQueuedRequestLink(runtime.monitor, requestTracking?.request_link_entry, {
    finalAction,
    clientHttpStatus,
    failureSummary: {
      type: clientDisconnected ? "client_disconnected" : "codex_retry_gateway_error",
      code: finalAction,
    },
  });
  setRequestTrackingOutcome(requestTracking, finalAction);
  if (clientDisconnected || !res || res.writableEnded) {
    return;
  }
  if (res.headersSent) {
    res.socket?.destroy();
    return;
  }
  res.writeHead(503, {
    "content-type": "application/json; charset=utf-8",
    connection: "close",
  });
  res.end(JSON.stringify({
    error: {
      message: queueFull
        ? "gateway admission queue is full"
        : "gateway is shutting down",
      type: "codex_retry_gateway_error",
      code: finalAction,
    },
  }));
}

function removeQueuedProxyWaiter(state, ticket) {
  const index = state.waiters.indexOf(ticket);
  if (index >= 0) {
    state.waiters.splice(index, 1);
  }
  if (ticket?.abortListener) {
    ticket.requestTracking?.client_disconnect_signal?.removeEventListener(
      "abort",
      ticket.abortListener,
    );
    ticket.abortListener = null;
  }
}

function settleQueuedProxyWaiter(runtime, ticket, reason, options = {}) {
  if (!ticket || ticket.settled) {
    return false;
  }
  ticket.settled = true;
  const state = getRequestConcurrencyState(runtime);
  removeQueuedProxyWaiter(state, ticket);
  finalizeQueuedProxyAdmission(runtime, ticket.requestTracking, ticket.res, reason);
  ticket.resolve(null);
  if (options.drain !== false) {
    drainProxyExecutionQueue(runtime);
  }
  return true;
}

function grantQueuedProxyExecutionSlot(runtime, ticket) {
  const state = getRequestConcurrencyState(runtime);
  if (!ticket || ticket.settled) {
    return null;
  }
  ticket.settled = true;
  removeQueuedProxyWaiter(state, ticket);
  const lease = { released: false };
  state.active_count += 1;
  markRequestLinkExecutionGranted(ticket.requestTracking?.request_link_entry);
  ticket.resolve(lease);
  return lease;
}

function grantProxyExecutionSlot(runtime) {
  const state = getRequestConcurrencyState(runtime);
  const lease = { released: false };
  state.active_count += 1;
  return lease;
}

function drainProxyExecutionQueue(runtime) {
  const state = getRequestConcurrencyState(runtime);
  if (state.draining) {
    return;
  }
  state.draining = true;
  try {
    while (state.waiters.length > 0) {
      const ticket = state.waiters[0];
      if (isQueuedProxyClientDisconnected(ticket)) {
        settleQueuedProxyWaiter(runtime, ticket, "client_disconnected", { drain: false });
        continue;
      }
      if (state.shutting_down || runtime.shutting_down) {
        settleQueuedProxyWaiter(runtime, ticket, "gateway_shutting_down", { drain: false });
        continue;
      }
      if (runtime.config?.max_concurrent_requests_enabled !== true) {
        grantQueuedProxyExecutionSlot(runtime, ticket);
        continue;
      }
      const limit = normalizeMaxConcurrentRequests(
        runtime.config?.max_concurrent_requests,
        DEFAULT_CONFIG.max_concurrent_requests,
      );
      if (state.active_count >= limit) {
        return;
      }
      grantQueuedProxyExecutionSlot(runtime, ticket);
    }
  } finally {
    state.draining = false;
  }
}

async function acquireProxyExecutionSlot(runtime, requestTracking, req, res) {
  const state = getRequestConcurrencyState(runtime);
  if (state.shutting_down || runtime.shutting_down) {
    finalizeQueuedProxyAdmission(runtime, requestTracking, res, "gateway_shutting_down");
    return null;
  }
  if (isQueuedProxyClientDisconnected({ requestTracking, req, res })) {
    finalizeQueuedProxyAdmission(runtime, requestTracking, res, "client_disconnected");
    return null;
  }
  if (runtime.config?.max_concurrent_requests_enabled !== true) {
    // 关闭限制时先同步放行旧 waiter，保证它们不会被后续直通请求跨越。
    drainProxyExecutionQueue(runtime);
    return grantProxyExecutionSlot(runtime);
  }
  const limit = normalizeMaxConcurrentRequests(
    runtime.config?.max_concurrent_requests,
    DEFAULT_CONFIG.max_concurrent_requests,
  );
  if (state.waiters.length === 0 && state.active_count < limit) {
    return grantProxyExecutionSlot(runtime);
  }
  const queueLimit = normalizeProviderPoolInteger(
    runtime.config?.provider_pool?.max_queued_requests,
    PROVIDER_POOL_MAX_QUEUED_REQUESTS,
    1,
    PROVIDER_POOL_MAX_QUEUED_REQUESTS,
    "provider_pool.max_queued_requests",
  );
  if (state.waiters.length >= queueLimit) {
    // 此处仍在读取请求体之前，拒绝不会创建 attempt 或触碰上游。
    finalizeQueuedProxyAdmission(runtime, requestTracking, res, "gateway_queue_full");
    return null;
  }
  const queuedAtMs = Date.now();
  markRequestLinkQueued(requestTracking?.request_link_entry, queuedAtMs);
  return new Promise((resolve) => {
    const ticket = {
      id: state.next_ticket_id,
      requestTracking,
      req,
      res,
      queued_at_ms: queuedAtMs,
      resolve,
      settled: false,
      abortListener: null,
    };
    state.next_ticket_id += 1;
    ticket.abortListener = () => {
      settleQueuedProxyWaiter(runtime, ticket, "client_disconnected");
    };
    requestTracking?.client_disconnect_signal?.addEventListener("abort", ticket.abortListener, {
      once: true,
    });
    state.waiters.push(ticket);
    if (isQueuedProxyClientDisconnected(ticket)) {
      settleQueuedProxyWaiter(runtime, ticket, "client_disconnected");
      return;
    }
    drainProxyExecutionQueue(runtime);
  });
}

function releaseProxyExecutionSlot(runtime, lease) {
  if (!lease || lease.released) {
    return;
  }
  lease.released = true;
  const state = getRequestConcurrencyState(runtime);
  state.active_count = Math.max(0, state.active_count - 1);
  drainProxyExecutionQueue(runtime);
}

function rejectQueuedProxyRequests(runtime) {
  const state = getRequestConcurrencyState(runtime);
  state.shutting_down = true;
  for (const ticket of [...state.waiters]) {
    settleQueuedProxyWaiter(runtime, ticket, "gateway_shutting_down", { drain: false });
  }
}

function normalizeInterceptErrorText(value, maxLength, options = {}) {
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim();
  if (!normalized || /[\u0000-\u001f\u007f-\u009f]/.test(normalized)) {
    return null;
  }
  if (normalized.length > maxLength) {
    return options.rejectOverlong ? null : normalized.slice(0, maxLength);
  }
  return normalized;
}

function normalizeInterceptErrorId(value) {
  return normalizeInterceptErrorText(value, 256, { rejectOverlong: true });
}

function normalizeInterceptErrorModel(value) {
  return normalizeInterceptErrorText(value, 256);
}

function normalizeInterceptErrorToken(value) {
  return sanitizeRequestLinkFailureIdentifier(value);
}

function normalizeInterceptErrorHttpStatus(value) {
  return Number.isInteger(value) && value >= 100 && value <= 599 ? value : null;
}

function normalizeInterceptErrorNonNegativeInteger(value) {
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function normalizeInterceptErrorPositiveInteger(value) {
  return Number.isSafeInteger(value) && value > 0 ? value : null;
}

function normalizeInterceptErrorContentPreview(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }
  if (
    typeof value.text !== "string" ||
    Buffer.byteLength(value.text, "utf8") > REQUEST_LINK_CONTENT_PREVIEW_LIMIT_BYTES
  ) {
    return null;
  }
  const normalized = cloneRequestLinkContentPreview(value);
  if (!normalized || typeof normalized.text !== "string") {
    return null;
  }
  return normalized;
}

function normalizeInterceptErrorIsoTime(value) {
  if (typeof value !== "string") {
    return null;
  }
  const timeMs = Date.parse(value);
  return Number.isFinite(timeMs) ? new Date(timeMs).toISOString() : null;
}

function normalizeInterceptErrorOutcome(value) {
  return value === "recovered" || value === "failed" ? value : "pending";
}

function normalizeInterceptErrorRecord(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }
  const attemptId = normalizeInterceptErrorId(value.attempt_id || value.record_id);
  const gatewayRequestId = normalizeInterceptErrorId(value.gateway_request_id);
  const occurredAt = normalizeInterceptErrorIsoTime(value.occurred_at);
  if (!attemptId || !gatewayRequestId || !occurredAt) {
    return null;
  }
  const recordId = normalizeInterceptErrorId(value.record_id) || attemptId;
  return {
    record_id: recordId,
    occurred_at: occurredAt,
    session_id: normalizeCodexTurnIdentifier(value.session_id),
    turn_id: normalizeCodexTurnIdentifier(value.turn_id),
    gateway_request_id: gatewayRequestId,
    attempt_id: attemptId,
    attempt_number: normalizeInterceptErrorPositiveInteger(value.attempt_number),
    request_link_seq: normalizeInterceptErrorPositiveInteger(value.request_link_seq),
    model: normalizeInterceptErrorModel(value.model),
    request_kind: normalizeInterceptErrorToken(value.request_kind),
    classification: normalizeInterceptErrorToken(value.classification) || "gateway_intercept",
    matched_current_rule: Boolean(value.matched_current_rule),
    policy_trigger: normalizeInterceptErrorToken(value.policy_trigger),
    policy_action: normalizeInterceptErrorToken(value.policy_action),
    retry_trigger: normalizeInterceptErrorToken(value.retry_trigger),
    retry_delay_ms: normalizeInterceptErrorNonNegativeInteger(value.retry_delay_ms),
    timeout_phase: normalizeInterceptErrorToken(value.timeout_phase),
    upstream_http_status: normalizeInterceptErrorHttpStatus(value.upstream_http_status),
    client_http_status: normalizeInterceptErrorHttpStatus(value.client_http_status),
    attempt_final_action: normalizeInterceptErrorToken(value.attempt_final_action),
    reasoning_tokens: normalizeRequestLinkTokenValue(value.reasoning_tokens),
    failure_summary: sanitizeRequestLinkFailureSummary(value.failure_summary),
    upstream_error_content: normalizeInterceptErrorContentPreview(value.upstream_error_content),
    request_outcome: normalizeInterceptErrorOutcome(value.request_outcome),
    request_completed_at: normalizeInterceptErrorIsoTime(value.request_completed_at),
    request_final_action: normalizeInterceptErrorToken(value.request_final_action),
    request_client_http_status: normalizeInterceptErrorHttpStatus(
      value.request_client_http_status,
    ),
  };
}

function compareInterceptErrorRecords(left, right) {
  const timeOrder = `${right.occurred_at || ""}`.localeCompare(`${left.occurred_at || ""}`);
  return timeOrder || `${left.record_id || ""}`.localeCompare(`${right.record_id || ""}`);
}

function replaceInterceptErrorStoreRecords(store, records) {
  store.records = records;
  store.records_by_attempt_id = new Map(
    records.map((record) => [record.attempt_id, record]),
  );
}

function measureInterceptErrorRecordBytes(record) {
  try {
    return Buffer.byteLength(JSON.stringify(record), "utf8");
  } catch {
    return 0;
  }
}

function refreshInterceptErrorStoreMemoryBytes(store) {
  store.memory_bytes = store.records.reduce(
    (total, record) => total + measureInterceptErrorRecordBytes(record),
    0,
  );
  return store.memory_bytes;
}

function pruneInterceptErrorStore(store, nowMs = Date.now()) {
  const cutoffMs = nowMs - INTERCEPT_ERROR_RETENTION_DAYS * 24 * 60 * 60 * 1000;
  const latestAllowedMs = nowMs + INTERCEPT_ERROR_FUTURE_SKEW_MS;
  const sorted = store.records
    .filter((record) => {
      const occurredAtMs = Date.parse(record.occurred_at);
      return (
        Number.isFinite(occurredAtMs) &&
        occurredAtMs >= cutoffMs &&
        occurredAtMs <= latestAllowedMs
      );
    })
    .sort(compareInterceptErrorRecords);
  const deduplicated = [];
  const seenAttemptIds = new Set();
  for (const record of sorted) {
    if (seenAttemptIds.has(record.attempt_id)) {
      continue;
    }
    seenAttemptIds.add(record.attempt_id);
    deduplicated.push(record);
  }
  const retained = deduplicated.slice(0, INTERCEPT_ERROR_MAX_RECORDS);
  const removedCount = Math.max(0, store.records.length - retained.length);
  replaceInterceptErrorStoreRecords(store, retained);
  store.pruned_records += removedCount;
  return removedCount;
}

function enforceInterceptErrorMemoryLimit(runtime) {
  const store = runtime.interceptErrors;
  const limits = getInterceptErrorPersistenceLimits(runtime);
  const maxBytes = Math.max(256 * 1024, Number(limits.memory_limit_bytes) || 0);
  let currentBytes = refreshInterceptErrorStoreMemoryBytes(store);
  let removedCount = 0;
  while (store.records.length > 0 && currentBytes > maxBytes) {
    const removedRecord = store.records.pop();
    removedCount += 1;
    currentBytes = Math.max(0, currentBytes - measureInterceptErrorRecordBytes(removedRecord));
  }
  if (removedCount > 0) {
    replaceInterceptErrorStoreRecords(store, store.records);
    store.pruned_records += removedCount;
    store.memory_limited_records += removedCount;
    logInterceptErrorStoreWarning(runtime, "memory_limit", { code: "records_trimmed" });
  }
  store.memory_bytes = currentBytes;
  return removedCount;
}

function logInterceptErrorStoreWarning(runtime, phase, error) {
  const at = new Date().toISOString();
  const code =
    normalizeInterceptErrorToken(error?.code) ||
    normalizeInterceptErrorToken(error?.name) ||
    "unknown_error";
  runtime.interceptErrors.degraded = true;
  runtime.interceptErrors.last_error_at = at;
  runtime.logger(`[intercept-error-store] phase=${phase} code=${code} at=${at}`);
}

function buildInterceptErrorFilePayload(store) {
  return {
    schema_version: INTERCEPT_ERROR_SCHEMA_VERSION,
    updated_at: new Date().toISOString(),
    retention_days: INTERCEPT_ERROR_RETENTION_DAYS,
    max_records: INTERCEPT_ERROR_MAX_RECORDS,
    records: store.records.map((record) => ({
      ...record,
      failure_summary: record.failure_summary ? { ...record.failure_summary } : null,
      upstream_error_content: cloneRequestLinkContentPreview(record.upstream_error_content),
    })),
  };
}

async function publishInterceptErrorStoreSnapshot(runtime, generation) {
  const store = runtime.interceptErrors;
  const tempPath = `${runtime.paths.interceptErrorsPath}.${process.pid}.${Date.now()}.${crypto.randomUUID()}.tmp`;
  try {
    const testDelayText = `${process.env.CODEX_RETRY_GATEWAY_TEST_INTERCEPT_WRITE_DELAY_MS || ""}`;
    const testDelayMs = /^\d+$/.test(testDelayText) ? Number(testDelayText) : 0;
    if (
      Number.isSafeInteger(testDelayMs) &&
      testDelayMs > 0 &&
      testDelayMs <= INTERCEPT_ERROR_TEST_MAX_DELAY_MS
    ) {
      await new Promise((resolve) => setTimeout(resolve, testDelayMs));
    }
    await mkdir(runtime.paths.stateRoot, { recursive: true });
    const payload = buildInterceptErrorFilePayload(store);
    await writeFile(tempPath, `${JSON.stringify(payload, null, 2)}\n`, "utf8");
    await rename(tempPath, runtime.paths.interceptErrorsPath);
    store.persisted_generation = Math.max(store.persisted_generation, generation);
    store.last_persisted_at = payload.updated_at;
    store.degraded = false;
    store.pending_record_count = 0;
    store.pending_byte_count = 0;
    store.retry_delay_ms = 0;
  } finally {
    try {
      await rm(tempPath, { force: true });
    } catch {
      // 临时文件清理失败不能改变代理或后续持久化语义。
    }
  }
}

function scheduleInterceptErrorStorePersist(runtime, { force = false } = {}) {
  const store = runtime.interceptErrors;
  store.write_requested = true;
  if (!isInterceptErrorPersistenceEnabled(runtime)) {
    return store.write_queue;
  }
  // 写失败后的退避窗口内，新的错误只保留在内存，不能绕过退避立即重试。
  if (store.retry_timer) {
    return store.write_queue;
  }
  const limits = getInterceptErrorPersistenceLimits(runtime);
  const shouldFlushNow = force ||
    store.pending_record_count >= limits.flush_record_threshold ||
    store.pending_byte_count >= limits.flush_byte_threshold;
  if (store.write_scheduled) {
    return store.write_queue;
  }
  if (shouldFlushNow && store.write_timer) {
    clearTimeout(store.write_timer);
    store.write_timer = null;
  }
  if (!shouldFlushNow && !store.write_timer) {
    store.write_timer = setTimeout(() => {
      store.write_timer = null;
      scheduleInterceptErrorStorePersist(runtime);
    }, limits.flush_max_delay_ms);
    store.write_timer.unref?.();
    return store.write_queue;
  }
  store.write_scheduled = true;
  store.write_queue = store.write_queue
    .catch(() => {})
    .then(async () => {
      while (store.write_requested) {
        store.write_requested = false;
        const generation = store.generation;
        try {
          await publishInterceptErrorStoreSnapshot(runtime, generation);
          store.retry_delay_ms = 0;
        } catch (error) {
          logInterceptErrorStoreWarning(runtime, "write", error);
          store.write_requested = true;
          store.retry_delay_ms = Math.min(
            Math.max(500, store.retry_delay_ms ? store.retry_delay_ms * 2 : 500),
            30 * 1000,
          );
          store.retry_timer = setTimeout(() => {
            store.retry_timer = null;
            if (runtime.shutting_down) {
              return;
            }
            scheduleInterceptErrorStorePersist(runtime);
          }, store.retry_delay_ms);
          store.retry_timer.unref?.();
          return;
        }
        if (store.generation > generation) {
          store.write_requested = true;
        }
      }
    })
    .finally(() => {
      store.write_scheduled = false;
      if (store.write_requested && !store.retry_timer) {
        scheduleInterceptErrorStorePersist(runtime);
      }
    });
  return store.write_queue;
}

async function flushObservabilityBeforeShutdown(runtime, timeoutMs = OBSERVABILITY_SHUTDOWN_FLUSH_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  const flushLogger = runtime?.logger?.flush;
  const waitForPending = async (pending) => {
    const remainingMs = Math.max(1, deadline - Date.now());
    await Promise.race([
      Promise.allSettled(pending),
      new Promise((resolve) => setTimeout(resolve, remainingMs)),
    ]);
  };
  if (!runtime || !shouldPersistObservability(runtime)) {
    if (typeof flushLogger === "function") {
      await waitForPending([Promise.resolve(flushLogger()).catch(() => {})]);
    }
    return;
  }
  const state = runtime.reasoningBehavior;
  for (const timer of state.flush_timers.values()) {
    clearTimeout(timer);
  }
  state.flush_timers.clear();
  for (const timer of state.flush_retry_timers.values()) {
    clearTimeout(timer);
  }
  state.flush_retry_timers.clear();

  const interceptStore = runtime.interceptErrors;
  const analyticsFlushes = [];
  for (const dateKey of state.daily_buffers.keys()) {
    analyticsFlushes.push(enqueueReasoningBehaviorFlush(runtime, dateKey, { ignoreRetry: true }));
  }
  if (interceptStore.write_timer) {
    clearTimeout(interceptStore.write_timer);
    interceptStore.write_timer = null;
  }
  if (interceptStore.retry_timer) {
    clearTimeout(interceptStore.retry_timer);
    interceptStore.retry_timer = null;
  }
  if (
    interceptStore.generation > interceptStore.persisted_generation ||
    interceptStore.pending_record_count > 0 ||
    interceptStore.write_requested
  ) {
    scheduleInterceptErrorStorePersist(runtime, { force: true });
  }
  // 关闭窗口内每个待写批次只尝试一次；持续 I/O 故障不能退化为紧密重试。
  await waitForPending([
    ...analyticsFlushes,
    ...state.daily_write_queues.values(),
    interceptStore.write_queue,
    typeof flushLogger === "function"
      ? Promise.resolve(flushLogger()).catch(() => {})
      : Promise.resolve(),
  ]);
}

function requestGatewayShutdown(runtime, exitCode = 0) {
  if (runtime.shutdown_promise) {
    return runtime.shutdown_promise;
  }
  runtime.shutting_down = true;
  retireProviderPoolRuntime(runtime.providerPoolRuntime, "gateway_shutting_down");
  if (runtime.providerPoolHealthTimer) {
    clearTimeout(runtime.providerPoolHealthTimer);
    runtime.providerPoolHealthTimer = null;
  }
  if (runtime.providerPoolAffinityTimer) {
    clearTimeout(runtime.providerPoolAffinityTimer);
    runtime.providerPoolAffinityTimer = null;
  }
  rejectQueuedProxyRequests(runtime);
  clearActiveProbeSchedule(runtime);
  runtime.shutdown_promise = (async () => {
    const deadline = Date.now() + OBSERVABILITY_SHUTDOWN_FLUSH_TIMEOUT_MS;
    // 先等待已进入 gateway 的请求完成。若先调用 server.close()，半上传请求体可能被底层
    // 连接关闭打断，导致最后一个样本无法收口和刷盘。
    await waitForInflightRequestsToSettle(runtime, deadline);
    const remainingMs = deadline - Date.now();
    if (remainingMs > 0) {
      await flushObservabilityBeforeShutdown(runtime, remainingMs);
    }
    const serverClosed = runtime.server?.listening
      ? new Promise((resolve) => runtime.server.close(resolve))
      : Promise.resolve();
    // 监听关闭只做 best effort，避免空闲 keep-alive 连接超过总关机预算。
    if (Date.now() < deadline) {
      await Promise.race([
        serverClosed,
        new Promise((resolve) => setTimeout(resolve, Math.max(1, deadline - Date.now()))),
      ]);
    }
  })()
    .catch((error) => {
      try {
        runtime.logger(`[shutdown-warning] code=flush_failed message=${error?.message || error}`);
      } catch {
        // 退出路径不能因日志故障卡住。
      }
    })
    .finally(() => {
      process.exit(exitCode);
    });
  return runtime.shutdown_promise;
}

function pruneAndPersistInterceptErrorStore(runtime, nowMs = Date.now()) {
  const removedCount = pruneInterceptErrorStore(runtime.interceptErrors, nowMs);
  const memoryRemovedCount = enforceInterceptErrorMemoryLimit(runtime);
  if (removedCount <= 0 && memoryRemovedCount <= 0) {
    return 0;
  }
  runtime.interceptErrors.generation += 1;
  runtime.interceptErrors.pending_record_count += Math.max(
    1,
    getInterceptErrorPersistenceLimits(runtime).flush_record_threshold,
  );
  scheduleInterceptErrorStorePersist(runtime, { force: true });
  return removedCount + memoryRemovedCount;
}

async function readBoundedInterceptErrorStoreSnapshot(snapshotPath) {
  const fileHandle = await open(snapshotPath, "r");
  try {
    const fileStats = await fileHandle.stat();
    if (!fileStats.isFile()) {
      const fileTypeError = new Error("intercept error snapshot is not a regular file");
      fileTypeError.code = "not_regular_file";
      throw fileTypeError;
    }
    if (fileStats.size > INTERCEPT_ERROR_MAX_FILE_BYTES) {
      const fileSizeError = new Error("intercept error snapshot exceeds the read limit");
      fileSizeError.code = "file_too_large";
      throw fileSizeError;
    }

    // 同一文件句柄最多读取上限加一字节，避免路径替换绕过启动载入上限。
    const buffer = Buffer.allocUnsafe(INTERCEPT_ERROR_MAX_FILE_BYTES + 1);
    let totalBytesRead = 0;
    while (totalBytesRead < buffer.length) {
      const { bytesRead } = await fileHandle.read(
        buffer,
        totalBytesRead,
        buffer.length - totalBytesRead,
        totalBytesRead,
      );
      if (bytesRead === 0) {
        break;
      }
      totalBytesRead += bytesRead;
    }
    if (totalBytesRead > INTERCEPT_ERROR_MAX_FILE_BYTES) {
      const fileSizeError = new Error("intercept error snapshot exceeds the read limit");
      fileSizeError.code = "file_too_large";
      throw fileSizeError;
    }
    return buffer.subarray(0, totalBytesRead).toString("utf8");
  } finally {
    await fileHandle.close();
  }
}

async function loadInterceptErrorStore(runtime, { preserveInMemory = false } = {}) {
  const store = runtime.interceptErrors;
  if (!isInterceptErrorPersistenceEnabled(runtime)) {
    store.persistence_enabled = false;
    return { status: "disabled" };
  }
  store.persistence_enabled = true;
  // 仅用于隔离测试，将 audit 切换期间的异步读盘窗口稳定化。
  const testReadDelayText = `${process.env.CODEX_RETRY_GATEWAY_TEST_INTERCEPT_READ_DELAY_MS || ""}`;
  const testReadDelayMs = /^\d+$/.test(testReadDelayText) ? Number(testReadDelayText) : 0;
  if (
    Number.isSafeInteger(testReadDelayMs) &&
    testReadDelayMs > 0 &&
    testReadDelayMs <= INTERCEPT_ERROR_TEST_MAX_DELAY_MS
  ) {
    await new Promise((resolve) => setTimeout(resolve, testReadDelayMs));
  }
  let rawText;
  try {
    rawText = await readBoundedInterceptErrorStoreSnapshot(runtime.paths.interceptErrorsPath);
  } catch (error) {
    if (error?.code === "ENOENT") {
      return { status: "missing" };
    }
    logInterceptErrorStoreWarning(runtime, "read", error);
    return { status: "read_failed" };
  }

  let payload;
  try {
    payload = JSON.parse(rawText);
  } catch (error) {
    logInterceptErrorStoreWarning(runtime, "decode", error);
    return { status: "decode_failed" };
  }
  if (
    payload?.schema_version !== INTERCEPT_ERROR_SCHEMA_VERSION ||
    !Array.isArray(payload?.records)
  ) {
    const schemaError = new Error("unsupported intercept error schema");
    schemaError.code = "unsupported_schema";
    logInterceptErrorStoreWarning(runtime, "schema", schemaError);
    return { status: "schema_failed" };
  }
  if (payload.records.length > INTERCEPT_ERROR_MAX_LOADED_RECORDS) {
    const recordLimitError = new Error("intercept error snapshot has too many records");
    recordLimitError.code = "record_limit_exceeded";
    logInterceptErrorStoreWarning(runtime, "schema", recordLimitError);
    return { status: "schema_failed" };
  }

  const normalizedRecords = payload.records
    .map(normalizeInterceptErrorRecord)
    .filter(Boolean);
  store.pruned_records += payload.records.length - normalizedRecords.length;
  // 读盘期间 gateway 仍可处理新请求；在 await 之后取当前内存，避免旧快照覆盖切换中的记录。
  const currentInMemoryRecords = preserveInMemory ? store.records.slice() : [];
  const mergedRecords = preserveInMemory
    ? [...new Map([
        ...normalizedRecords.map((record) => [record.attempt_id, record]),
        ...currentInMemoryRecords.map((record) => [record.attempt_id, record]),
      ]).values()]
    : normalizedRecords;
  replaceInterceptErrorStoreRecords(store, mergedRecords);
  const removedCount = pruneInterceptErrorStore(store);
  const memoryRemovedCount = enforceInterceptErrorMemoryLimit(runtime);
  store.last_persisted_at = normalizeInterceptErrorIsoTime(payload.updated_at);
  store.degraded = false;
  if (
    removedCount > 0 ||
    memoryRemovedCount > 0 ||
    normalizedRecords.length !== payload.records.length ||
    currentInMemoryRecords.length > 0
  ) {
    store.generation += 1;
    store.pending_record_count = Math.max(
      store.pending_record_count,
      getInterceptErrorPersistenceLimits(runtime).flush_record_threshold,
    );
    scheduleInterceptErrorStorePersist(runtime, { force: true });
  }
  return { status: "loaded" };
}

function clearReasoningBehaviorFlushTimers(runtime, { includeRetries = false } = {}) {
  const state = runtime.reasoningBehavior;
  for (const timer of state.flush_timers.values()) {
    clearTimeout(timer);
  }
  state.flush_timers.clear();
  if (!includeRetries) {
    return;
  }
  for (const timer of state.flush_retry_timers.values()) {
    clearTimeout(timer);
  }
  state.flush_retry_timers.clear();
  state.flush_retry_delays.clear();
}

function clearInterceptErrorPersistTimers(store, { includeRetry = false } = {}) {
  if (store.write_timer) {
    clearTimeout(store.write_timer);
    store.write_timer = null;
  }
  if (!includeRetry || !store.retry_timer) {
    return;
  }
  clearTimeout(store.retry_timer);
  store.retry_timer = null;
  store.retry_delay_ms = 0;
}

/**
 * 配置保存后只调整观测子系统；请求转发与已有写入队列保持原有生命周期。
 */
async function applyObservabilityConfigUpdate(runtime, previousConfig) {
  const previousObservability = normalizeObservabilityConfig(previousConfig?.observability);
  const nextObservability = normalizeObservabilityConfig(runtime.config?.observability);
  const wasAudit = previousObservability.persistence_mode === "audit";
  const isAudit = nextObservability.persistence_mode === "audit";
  runtime.logger?.updateOptions?.(nextObservability.logs);

  const reasoningState = runtime.reasoningBehavior;
  clearReasoningBehaviorFlushTimers(runtime, { includeRetries: !isAudit });
  enforceReasoningBehaviorCacheMemoryLimit(runtime);
  const interceptStore = runtime.interceptErrors;
  clearInterceptErrorPersistTimers(interceptStore, { includeRetry: !isAudit });

  if (!isAudit) {
    // 只停止后续落盘，既有 analytics / 错误历史文件由用户自行决定是否保留。
    // 但新的内存上限必须立即作用于已经积压的轻量数据，不能等下一条请求才收敛。
    const droppedAnalyticsCount = reasoningState.buffered_bytes_total >
      nextObservability.analytics.memory_limit_bytes
      ? discardOldestBufferedReasoningSamples(
          runtime,
          nextObservability.analytics.memory_limit_bytes,
        )
      : 0;
    if (droppedAnalyticsCount > 0) {
      logReasoningBehaviorMemoryWarning(runtime, "memory_limit_reached_after_config_update");
    }
    enforceInterceptErrorMemoryLimit(runtime);
    interceptStore.persistence_enabled = false;
    interceptStore.write_requested = false;
    return;
  }

  interceptStore.persistence_enabled = true;
  if (!wasAudit) {
    // 切换到审计模式时，先合并已有快照，避免内存错误记录覆盖历史审计数据。
    await loadInterceptErrorStore(runtime, { preserveInMemory: true });
  }

  const beforeInterceptMemoryLimit = interceptStore.records.length;
  const memoryRemovedCount = enforceInterceptErrorMemoryLimit(runtime);
  if (memoryRemovedCount > 0 || interceptStore.records.length !== beforeInterceptMemoryLimit) {
    interceptStore.generation += 1;
    interceptStore.pending_record_count = Math.max(
      interceptStore.pending_record_count,
      nextObservability.intercept_errors.flush_record_threshold,
    );
  }

  const dateKeys = [...reasoningState.daily_buffers.keys()];
  if (reasoningState.buffered_bytes_total > nextObservability.analytics.memory_limit_bytes) {
    // 审计模式下先将旧内存批次交给串行写队列，只有写失败回流后才按内存上限裁剪。
    for (const dateKey of dateKeys) {
      enqueueReasoningBehaviorFlush(runtime, dateKey);
    }
    logReasoningBehaviorMemoryWarning(runtime, "flush_forced_by_config_memory_limit");
  } else {
    for (const dateKey of dateKeys) {
      scheduleReasoningBehaviorFlush(runtime, dateKey);
    }
  }

  if (
    interceptStore.generation > interceptStore.persisted_generation ||
    interceptStore.pending_record_count > 0 ||
    interceptStore.write_requested
  ) {
    // 从纯内存切换过来的记录应尽快进入审计队列；原 audit 重试则仍尊重退避计时。
    const persistTask = scheduleInterceptErrorStorePersist(runtime, { force: !wasAudit });
    if (!wasAudit) {
      await persistTask;
    }
  }
}

function classifyInterceptErrorSample(sample) {
  return (
    normalizeInterceptErrorToken(sample?.policy_trigger) ||
    normalizeInterceptErrorToken(sample?.timeout_phase) ||
    normalizeInterceptErrorToken(sample?.failure_summary?.code) ||
    (sample?.matched_current_rule ? "reasoning_tokens" : null) ||
    "gateway_intercept"
  );
}

function resolveInterceptErrorRequestOutcome(sample) {
  if (isRequestLinkIntermediateAction(sample?.final_action)) {
    return "pending";
  }
  const clientSucceeded =
    Number.isInteger(sample?.client_http_status) &&
    sample.client_http_status >= 200 &&
    sample.client_http_status < 400;
  return clientSucceeded && !isRequestLinkFailureAction(sample?.final_action)
    ? "recovered"
    : "failed";
}

function buildInterceptErrorRecord(runtime, sample) {
  if (
    !Number.isFinite(sample?.upstream_fetch_started_at_ms) ||
    sample?.blocked_by_gateway !== true
  ) {
    return null;
  }
  const attemptId = normalizeInterceptErrorId(sample.attempt_id);
  const gatewayRequestId = normalizeInterceptErrorId(sample.gateway_request_id);
  if (!attemptId || !gatewayRequestId) {
    return null;
  }
  const requestLink = runtime.monitor.request_link_entries_by_gateway_request_id.get(
    gatewayRequestId,
  );
  const requestOutcome = resolveInterceptErrorRequestOutcome(sample);
  const occurredAt =
    normalizeInterceptErrorIsoTime(sample.request_finished_at) ||
    normalizeInterceptErrorIsoTime(sample.ts) ||
    new Date().toISOString();
  return normalizeInterceptErrorRecord({
    record_id: attemptId,
    occurred_at: occurredAt,
    session_id: sample.session_id,
    turn_id: sample.turn_id,
    gateway_request_id: gatewayRequestId,
    attempt_id: attemptId,
    attempt_number: Number.isInteger(sample.internal_retry_attempt_index)
      ? sample.internal_retry_attempt_index + 1
      : null,
    request_link_seq: requestLink?.seq,
    model:
      sample.request_model ||
      sample.final_response_model ||
      sample.stream_model ||
      sample.upstream_model ||
      sample.local_config_model,
    request_kind: sample.request_kind,
    classification: classifyInterceptErrorSample(sample),
    matched_current_rule: sample.matched_current_rule,
    policy_trigger: sample.policy_trigger,
    policy_action: sample.policy_action,
    retry_trigger: sample.retry_trigger,
    retry_delay_ms: sample.retry_delay_ms,
    timeout_phase: sample.timeout_phase,
    upstream_http_status: sample.upstream_http_status,
    client_http_status: sample.client_http_status,
    attempt_final_action: sample.final_action,
    reasoning_tokens: sample.reasoning_tokens,
    failure_summary: sample.failure_summary,
    upstream_error_content: sample.upstream_error_content,
    request_outcome: requestOutcome,
    request_completed_at: requestOutcome === "pending" ? null : occurredAt,
    request_final_action: requestOutcome === "pending" ? null : sample.final_action,
    request_client_http_status:
      requestOutcome === "pending" ? null : sample.client_http_status,
  });
}

function recordInterceptErrorSample(runtime, sample) {
  const store = runtime?.interceptErrors;
  if (!store) {
    return;
  }
  try {
    let changed = false;
    const record = buildInterceptErrorRecord(runtime, sample);
    if (record) {
      const existing = store.records_by_attempt_id.get(record.attempt_id);
      if (existing) {
        Object.assign(existing, record);
      } else {
        store.records.push(record);
      }
      changed = true;
    }

    const gatewayRequestId = normalizeInterceptErrorId(sample?.gateway_request_id);
    const requestOutcome = resolveInterceptErrorRequestOutcome(sample);
    if (gatewayRequestId && requestOutcome !== "pending") {
      const requestCompletedAt =
        normalizeInterceptErrorIsoTime(sample.request_finished_at) || new Date().toISOString();
      for (const existing of store.records) {
        if (existing.gateway_request_id !== gatewayRequestId) {
          continue;
        }
        existing.request_outcome = requestOutcome;
        existing.request_completed_at = requestCompletedAt;
        existing.request_final_action = normalizeInterceptErrorToken(sample.final_action);
        existing.request_client_http_status = normalizeInterceptErrorHttpStatus(
          sample.client_http_status,
        );
        changed = true;
      }
    }
    if (!changed) {
      return;
    }
    pruneInterceptErrorStore(store);
    enforceInterceptErrorMemoryLimit(runtime);
    store.generation += 1;
    store.pending_record_count += 1;
    store.pending_byte_count += measureInterceptErrorRecordBytes(record || sample);
    scheduleInterceptErrorStorePersist(runtime);
  } catch (error) {
    logInterceptErrorStoreWarning(runtime, "record", error);
  }
}

function normalizeInterceptErrorQueryLimit(value, fallback, maximum) {
  const normalized = `${value ?? ""}`.trim();
  if (!/^\d+$/.test(normalized)) {
    return fallback;
  }
  const parsed = Number(normalized);
  if (!Number.isSafeInteger(parsed)) {
    return fallback;
  }
  return Math.min(maximum, Math.max(1, parsed));
}

function buildInterceptErrorsSnapshot(store, options = {}) {
  const groupLimit = normalizeInterceptErrorQueryLimit(
    options.groupLimit,
    INTERCEPT_ERROR_DEFAULT_GROUP_LIMIT,
    INTERCEPT_ERROR_MAX_GROUP_LIMIT,
  );
  const perGroupLimit = normalizeInterceptErrorQueryLimit(
    options.perGroupLimit,
    INTERCEPT_ERROR_DEFAULT_PER_GROUP_LIMIT,
    INTERCEPT_ERROR_MAX_PER_GROUP_LIMIT,
  );
  const groupedRecords = new Map();
  for (const record of store.records) {
    const groupKey = record.session_id
      ? `session:${record.session_id}`
      : `gateway_request:${record.gateway_request_id}`;
    const records = groupedRecords.get(groupKey) || [];
    records.push(record);
    groupedRecords.set(groupKey, records);
  }
  const allGroups = [...groupedRecords.entries()]
    .map(([groupKey, records]) => {
      const sortedRecords = records.slice().sort(compareInterceptErrorRecords);
      const latest = sortedRecords[0];
      const returnedRecords = sortedRecords.slice(0, perGroupLimit).map((record) => ({
        ...record,
        failure_summary: record.failure_summary ? { ...record.failure_summary } : null,
        upstream_error_content: cloneRequestLinkContentPreview(record.upstream_error_content),
      }));
      return {
        group_key: groupKey,
        session_id: latest.session_id,
        gateway_request_id: latest.session_id ? null : latest.gateway_request_id,
        total_errors: sortedRecords.length,
        returned_errors: returnedRecords.length,
        omitted_errors: Math.max(0, sortedRecords.length - returnedRecords.length),
        latest_at: latest.occurred_at,
        latest_classification: latest.classification,
        latest_outcome: latest.request_outcome,
        latest_model: latest.model,
        latest_upstream_http_status: latest.upstream_http_status,
        latest_client_http_status: latest.client_http_status,
        records: returnedRecords,
      };
    })
    .sort((left, right) => {
      const timeOrder = `${right.latest_at || ""}`.localeCompare(`${left.latest_at || ""}`);
      return timeOrder || left.group_key.localeCompare(right.group_key);
    });
  const groups = allGroups.slice(0, groupLimit);
  return {
    schema_version: INTERCEPT_ERROR_SCHEMA_VERSION,
    retention_days: INTERCEPT_ERROR_RETENTION_DAYS,
    max_records: INTERCEPT_ERROR_MAX_RECORDS,
    total_records: store.records.length,
    pruned_records: store.pruned_records,
    group_limit: groupLimit,
    max_group_limit: INTERCEPT_ERROR_MAX_GROUP_LIMIT,
    per_group_limit: perGroupLimit,
    max_per_group_limit: INTERCEPT_ERROR_MAX_PER_GROUP_LIMIT,
    total_groups: allGroups.length,
    returned_groups: groups.length,
    omitted_groups: Math.max(0, allGroups.length - groups.length),
    persistence_status: store.persistence_enabled === false
      ? "disabled"
      : store.degraded
        ? "degraded"
        : "ready",
    pending_write:
      store.persistence_enabled !== false && store.persisted_generation < store.generation,
    last_persisted_at: store.last_persisted_at,
    last_error_at: store.last_error_at,
    groups,
  };
}

function parseJsonSafely(buffer) {
  try {
    return JSON.parse(buffer.toString("utf8"));
  } catch {
    return null;
  }
}

function matchPath(config, pathname) {
  return config.endpoints.includes(normalizePath(pathname));
}

function reasoningMatched(config, reasoning) {
  if (!Number.isInteger(reasoning)) {
    return false;
  }
  if (normalizeReasoningMatchMode(config?.reasoning_match_mode) === REASONING_MATCH_MODE_FORMULA_518N_MINUS_2) {
    return reasoning >= 516 && (reasoning + 2) % 518 === 0;
  }
  return Array.isArray(config?.reasoning_equals) && config.reasoning_equals.includes(reasoning);
}

function isFinalAnswerOnlyStructure(structure) {
  return (
    Boolean(structure?.has_final_answer) &&
    !structure?.has_commentary &&
    !structure?.has_tool_call &&
    !structure?.has_reasoning_item
  );
}

function isContextCompactionExemptReasoning(reasoning) {
  return reasoning === 0;
}

function shouldInterceptFinalAnswerOnlyReasoning(reasoning) {
  return reasoning !== 0;
}

function buildInterceptRuleMatch(config, reasoning, reasoningSample, structure) {
  const mode = normalizeInterceptRuleMode(config?.intercept_rule_mode);
  if (mode === INTERCEPT_RULE_MODE_NONE) {
    return {
      mode,
      matched: false,
      reasonForLog: "reasoning_rule=disabled",
      blockedReasoning: reasoning,
    };
  }
  if (
    reasoningSample?.request_kind === REQUEST_KIND_CONTEXT_COMPACTION &&
    isContextCompactionExemptReasoning(reasoning)
  ) {
    return {
      mode,
      matched: false,
      reasonForLog:
        `request_kind=${REQUEST_KIND_CONTEXT_COMPACTION} ` +
        `intercept_exempt_reason=${REQUEST_KIND_CONTEXT_COMPACTION} reasoning_tokens=${reasoning}`,
      blockedReasoning: reasoning,
      exemptReason: REQUEST_KIND_CONTEXT_COMPACTION,
    };
  }
  if (mode === INTERCEPT_RULE_MODE_FINAL_ONLY_HIGH_XHIGH) {
    const effort = normalizeReasoningEffort(reasoningSample?.request_reasoning_effort);
    const finalAnswerOnly = isFinalAnswerOnlyStructure(structure);
    const reasoningAllowed = shouldInterceptFinalAnswerOnlyReasoning(reasoning);
    return {
      mode,
      matched: finalAnswerOnly && reasoningAllowed && FINAL_ONLY_INTERCEPT_EFFORTS.has(effort),
      reasonForLog:
        `final_answer_only=${finalAnswerOnly ? "true" : "false"} ` +
        `effort=${effort || "unknown"} reasoning_tokens=${reasoning} ` +
        `zero_reasoning_excluded=${reasoning === 0 ? "true" : "false"}`,
      blockedReasoning: reasoning,
    };
  }
  return {
    mode,
    matched: reasoningMatched(config, reasoning),
    reasonForLog: `reasoning_tokens=${reasoning}`,
    blockedReasoning: reasoning,
  };
}

function applyInterceptExemptionToSample(sample, ruleMatch) {
  if (ruleMatch?.exemptReason) {
    sample.intercept_exempt_reason = ruleMatch.exemptReason;
  }
}

function isExpectedStreamTermination(error) {
  if (!error) {
    return false;
  }
  if (error.name === "AbortError") {
    return true;
  }
  return error instanceof TypeError && error.message === "terminated";
}

function isRetryableUpstreamFetchError(error) {
  if (!error) {
    return false;
  }
  return error instanceof TypeError && error.message === "fetch failed";
}

const UPSTREAM_STREAM_CANCEL_CLEANUP_TIMEOUT_MS = 1000;

/** 等待 reader cancel 完成或到达有界 cleanup 点，避免提前归还 physical lease。 */
async function settleUpstreamStreamReaderCancel(reader) {
  if (!reader?.cancel) return;
  let timeout = null;
  try {
    await Promise.race([
      Promise.resolve().then(() => reader.cancel()).catch(() => {}),
      new Promise((resolve) => {
        timeout = setTimeout(resolve, UPSTREAM_STREAM_CANCEL_CLEANUP_TIMEOUT_MS);
      }),
    ]);
  } finally {
    if (timeout) clearTimeout(timeout);
  }
}

function isResponsesPath(pathname) {
  return pathname === "/responses" || pathname === "/v1/responses";
}

function cloneJsonValue(value) {
  if (value === undefined) {
    return undefined;
  }
  return JSON.parse(JSON.stringify(value));
}

function normalizeResponsesInputItemForContinuation(item) {
  if (typeof item === "string") {
    return {
      type: "message",
      role: "user",
      content: item,
    };
  }
  return cloneJsonValue(item);
}

function sanitizeResponsesInputItemForContinuationReplay(item) {
  const normalized = normalizeResponsesInputItemForContinuation(item);
  if (!normalized || normalized?.type === "reasoning") {
    return null;
  }
  return stripEncryptedContent(normalized);
}

function normalizeResponsesInputForContinuation(input) {
  const items = Array.isArray(input)
    ? input
    : input === undefined || input === null
      ? []
      : [input];
  return items
    .map(sanitizeResponsesInputItemForContinuationReplay)
    .filter((item) => item !== null && item !== undefined);
}

function removeContinuationEncryptedInclude(include) {
  if (!Array.isArray(include)) {
    return include;
  }
  const items = include.map((item) => `${item}`).filter((item) => item !== CONTINUATION_ENCRYPTED_INCLUDE);
  return items.length > 0 ? items : undefined;
}
function stripEncryptedContent(value) {
  if (Array.isArray(value)) {
    return value.map(stripEncryptedContent);
  }
  if (!value || typeof value !== "object") {
    return value;
  }
  const stripped = {};
  for (const [key, entry] of Object.entries(value)) {
    if (key === "encrypted_content") {
      continue;
    }
    stripped[key] = stripEncryptedContent(entry);
  }
  return stripped;
}

function normalizeEscapedEncryptedContentKey(value) {
  const raw = `${value || ""}`;
  return raw.replace(/\\+u([0-9a-f]{4})/gi, (match, hex) => {
    const codePoint = Number.parseInt(hex, 16);
    if (Number.isInteger(codePoint) && codePoint >= 0x20 && codePoint <= 0x7e) {
      return String.fromCharCode(codePoint);
    }
    return match;
  });
}

function textMayContainEncryptedContent(value) {
  return normalizeEscapedEncryptedContentKey(value).includes("encrypted_content");
}

function findRedactableTextValueEnd(text, startIndex) {
  let index = startIndex;
  while (index < text.length && /\s/.test(text[index])) {
    index += 1;
  }
  if (index >= text.length) {
    return index;
  }
  const first = text[index];
  if (first === '"' || first === "'") {
    const quote = first;
    index += 1;
    let escaped = false;
    while (index < text.length) {
      const char = text[index];
      if (escaped) {
        escaped = false;
        index += 1;
        continue;
      }
      if (char === "\\") {
        escaped = true;
        index += 1;
        continue;
      }
      if (char === quote) {
        return index + 1;
      }
      index += 1;
    }
    return text.length;
  }
  if (first === "{" || first === "[") {
    const stack = [first];
    index += 1;
    let inString = false;
    let quote = "";
    let escaped = false;
    while (index < text.length) {
      const char = text[index];
      if (inString) {
        if (escaped) {
          escaped = false;
        } else if (char === "\\") {
          escaped = true;
        } else if (char === quote) {
          inString = false;
        }
        index += 1;
        continue;
      }
      if (char === '"' || char === "'") {
        inString = true;
        quote = char;
        index += 1;
        continue;
      }
      if (char === "{" || char === "[") {
        stack.push(char);
      } else if (char === "}" || char === "]") {
        const expected = char === "}" ? "{" : "[";
        if (stack[stack.length - 1] === expected) {
          stack.pop();
        }
        if (stack.length === 0) {
          return index + 1;
        }
      }
      index += 1;
    }
    return text.length;
  }
  while (index < text.length && !/[\r\n,}\]]/.test(text[index])) {
    index += 1;
  }
  return index;
}

function redactEncryptedContentText(value) {
  const raw = `${value || ""}`;
  const text = normalizeEscapedEncryptedContentKey(raw);
  if (!text.includes("encrypted_content")) {
    return raw;
  }
  const keyPattern = /(["']?)encrypted_content\1\s*:/gi;
  let result = "";
  let lastIndex = 0;
  let matched = false;
  for (const match of text.matchAll(keyPattern)) {
    matched = true;
    result += text.slice(lastIndex, match.index);
    result += '"redacted_sensitive_content":true';
    lastIndex = findRedactableTextValueEnd(text, match.index + match[0].length);
  }
  if (!matched) {
    const assignmentPattern = /encrypted_content\s*=\s*[^\r\n,;&]+/gi;
    if (assignmentPattern.test(text)) {
      return text
        .replace(assignmentPattern, "redacted_sensitive_content=true")
        .replace(/encrypted_content/gi, "redacted_sensitive_content");
    }
    return text.replace(/encrypted_content/gi, "redacted_sensitive_content");
  }
  result += text.slice(lastIndex);
  return result.replace(/encrypted_content/gi, "redacted_sensitive_content");
}

function stripEncryptedContentFromBodyBuffer(buffer) {
  const parsed = parseJsonSafely(buffer);
  if (parsed) {
    return Buffer.from(JSON.stringify(stripEncryptedContent(parsed)), "utf8");
  }
  if (textMayContainEncryptedContent(Buffer.isBuffer(buffer) ? buffer.toString("utf8") : `${buffer || ""}`)) {
    return Buffer.from(JSON.stringify({ type: "gateway.redacted", redacted: true }), "utf8");
  }
  return Buffer.isBuffer(buffer) ? buffer : Buffer.from(`${buffer || ""}`, "utf8");
}

function stripEncryptedContentFromSseBody(buffer) {
  const text = Buffer.isBuffer(buffer) ? buffer.toString("utf8") : `${buffer || ""}`;
  const blocks = text.split(/\r?\n\r?\n/);
  const transformed = blocks
    .map((block) => {
      if (!block) {
        return block;
      }
      const lines = block.split(/\r?\n/);
      const nonDataLines = lines.filter((line) => !line.startsWith("data:"));
      const sanitizedNonDataLines = nonDataLines.map((line) =>
        textMayContainEncryptedContent(line) ? redactEncryptedContentText(line) : line,
      );
      const nonDataWasRedacted = sanitizedNonDataLines.some((line, index) => line !== nonDataLines[index]);
      const originalDataLines = lines.filter((line) => line.startsWith("data:"));
      const dataLines = originalDataLines.map((line) => line.replace(/^data:\s?/, ""));
      const rebuildWithOriginalData = () => [
        ...sanitizedNonDataLines,
        ...originalDataLines,
      ].join("\n");
      if (dataLines.length === 0) {
        return textMayContainEncryptedContent(block) ? redactEncryptedContentText(block) : block;
      }
      const payloadText = dataLines.join("\n");
      if (payloadText === "[DONE]") {
        return nonDataWasRedacted ? rebuildWithOriginalData() : block;
      }
      try {
        const strippedPayload = stripEncryptedContent(JSON.parse(payloadText));
        return [
          ...sanitizedNonDataLines,
          `data: ${JSON.stringify(strippedPayload)}`,
        ].join("\n");
      } catch {
        if (textMayContainEncryptedContent(payloadText)) {
          return [
            ...sanitizedNonDataLines,
            `data: ${JSON.stringify({ type: "gateway.redacted", redacted: true })}`,
          ].join("\n");
        }
        return nonDataWasRedacted ? rebuildWithOriginalData() : block;
      }
    })
    .join("\n\n");
  return Buffer.from(transformed, "utf8");
}
function appendContinuationRecoveryFoldRound(requestTracking) {
  if (requestTracking) {
    requestTracking.continuation_recovery_fold_chunks = [];
  }
}

function buildContinuationRecoveryFoldedBody(_requestTracking, finalBuffer) {
  return finalBuffer;
}
function buildContinuationMarkerItem(config) {
  return {
    type: "message",
    role: "assistant",
    phase: "commentary",
    content: [
      {
        type: "output_text",
        text: normalizeContinuationMarkerText(config?.continuation_marker_text),
      },
    ],
  };
}

function buildContinuationRecoveryRequestBody(config, baseRequestJson) {
  const nextBody = cloneJsonValue(baseRequestJson || {}) || {};
  delete nextBody.previous_response_id;
  const nextInclude = removeContinuationEncryptedInclude(nextBody.include);
  if (nextInclude === undefined) {
    delete nextBody.include;
  } else {
    nextBody.include = nextInclude;
  }
  nextBody.stream = true;
  nextBody.input = [
    ...normalizeResponsesInputForContinuation(baseRequestJson?.input),
    buildContinuationMarkerItem(config),
  ];
  return {
    requestJson: nextBody,
    requestBody: Buffer.from(JSON.stringify(nextBody), "utf8"),
  };
}

function maybePrepareContinuationRecoveryRequestBody(
  _config,
  _pathname,
  requestJson,
  requestBody,
  _options = {},
) {
  return { requestJson, requestBody, autoAddedEncryptedReasoning: false };
}

function shouldStripEncryptedContentFromContinuationResponse(config, pathname, shouldInspect, requestJson) {
  return Boolean(
    normalizeInterceptRuleMode(config?.intercept_rule_mode) !== INTERCEPT_RULE_MODE_NONE &&
      shouldInspect &&
      isResponsesPath(pathname) &&
      requestJson?.stream &&
      normalizeStreamAction(config.stream_action) === STREAM_ACTION_CONTINUATION_RECOVERY,
  );
}
function getRequestPathname(req) {
  try {
    return normalizePath(new URL(req.url, `http://${req.headers.host || "127.0.0.1"}`).pathname);
  } catch {
    return "(unknown)";
  }
}

function logUpstreamFetchFailure(logger, req, error) {
  const pathname = getRequestPathname(req);
  logger?.(`[upstream-error] fetch failed path=${pathname} message=${error?.message || error}`);
}

function inspectSseChunk(state, chunk) {
  const bomRemovedCountBefore = state.bom_removed_count;
  const oversizedEventCountBefore = state.oversized_event_count;
  const oversizedCandidateEventCountBefore = state.oversized_candidate_event_count;
  const unrecognizedEventCountBefore = state.unrecognized_event_count;
  const payloads = parseSsePayloads(state, chunk);
  let reasoning = null;
  for (const payload of payloads) {
    const extracted = extractReasoningTokens(payload);
    if (extracted !== null) {
      reasoning = extracted;
    }
  }
  return {
    reasoning,
    payloads,
    bomRemoved: state.bom_removed_count > bomRemovedCountBefore,
    oversizedEvent: state.oversized_event_count > oversizedEventCountBefore,
    oversizedSseCandidate:
      state.oversized_candidate_event_count > oversizedCandidateEventCountBefore,
    unrecognizedEvent: state.unrecognized_event_count > unrecognizedEventCountBefore,
  };
}

/**
 * bypass 响应仍按原合同完整转发，但 affinity discovery 只检查有界前缀。
 */
async function readProviderPoolAffinityBypassStream(
  upstreamResponse,
  { discoveryEnabled, isStateNotFoundPayload },
) {
  const reader = upstreamResponse.body.getReader();
  const chunks = [];
  const inspectionState = createSseInspectionState(true);
  let totalBytes = 0;
  let discoveryOpen = Boolean(discoveryEnabled);
  let stateNotFoundPayload = null;

  const inspectPayloads = (payloads) => {
    if (!discoveryOpen || typeof isStateNotFoundPayload !== "function") return false;
    for (const payload of payloads) {
      if (!isStateNotFoundPayload(payload)) continue;
      stateNotFoundPayload = payload;
      return true;
    }
    return false;
  };

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        inspectPayloads(flushSsePayloads(inspectionState, { endOfStream: true }));
        break;
      }
      const chunk = Buffer.from(value);
      chunks.push(chunk);
      totalBytes += chunk.length;
      if (discoveryOpen && totalBytes > PRE_PROGRESS_BUFFER_LIMIT_BYTES) {
        discoveryOpen = false;
      }
      const payloads = parseSsePayloads(inspectionState, chunk);
      if (inspectPayloads(payloads)) {
        await settleUpstreamStreamReaderCancel(reader);
        break;
      }
    }
  } catch (error) {
    await settleUpstreamStreamReaderCancel(reader);
    throw error;
  }

  return {
    body: Buffer.concat(chunks, totalBytes),
    discoveryOpen,
    stateNotFoundPayload,
  };
}

async function handleNonStreaming({
  runtime,
  config,
  logger,
  monitor,
  pathname,
  requestTracking,
  modelContext,
  reasoningSample,
  structureAccumulator,
  upstreamResponse,
  res,
  latencyGuard,
  onProviderPoolUpstreamOutcome = null,
  isProviderPoolAffinityStateNotFoundPayload = null,
  onProviderPoolAffinitySuccess = null,
  stripProviderPoolSetCookie = false,
}) {
  const throwIfTotalDeadlineExpired = (message) => {
    if (latencyGuard?.expireTotalDeadlineIfNeeded({ overrideExisting: true })) {
      throw new Error(message);
    }
  };
  const bodyBuffer = Buffer.from(await upstreamResponse.arrayBuffer());
  throwIfTotalDeadlineExpired("upstream total deadline expired before non-stream completion");
  if (bodyBuffer.length > 0) {
    markReasoningSampleFinalChunk(reasoningSample);
  }
  const parsed = isJsonContentType(upstreamResponse.headers.get("content-type"))
    ? parseJsonSafely(bodyBuffer)
    : null;
  if (parsed) {
    applyPayloadModelSignals(modelContext, parsed, { fromFinalResponse: true });
    modelContext.upstreamModel = modelContext.upstreamModel || modelContext.finalResponseModel;
    applyParsedUsageToReasoningSample(reasoningSample, parsed);
    applyStructureSignalsFromPayload(parsed, structureAccumulator);
  }
  const hasMeaningfulProgress =
    (parsed && payloadHasMeaningfulProgress(parsed)) ||
    (!parsed && bodyBuffer.length > 0);
  if (hasMeaningfulProgress) {
    const progressAtMs = Date.now();
    if (!latencyGuard?.markFirstProgress()) {
      throw new Error("upstream first progress deadline expired before non-stream progress");
    }
    markReasoningSampleFirstProgress(reasoningSample, progressAtMs);
    markReasoningSampleFirstContent(reasoningSample, progressAtMs);
  } else if (!latencyGuard?.endFirstProgressWindow()) {
    throw new Error("upstream first progress deadline expired before non-stream completion");
  }
  const reasoning = parsed ? extractReasoningTokens(parsed) : null;
  const ruleMatch = buildInterceptRuleMatch(config, reasoning, reasoningSample, structureAccumulator);
  applyInterceptExemptionToSample(reasoningSample, ruleMatch);
  const matched = ruleMatch.matched;
  const upstreamPolicy = classifyUpstreamErrorPolicy(
    config,
    upstreamResponse,
    parsed,
    bodyBuffer,
  );
  const affinityStateNotFound = isProviderPoolAffinityStateNotFoundPayload?.(parsed) === true;
  if (!affinityStateNotFound) {
    onProviderPoolUpstreamOutcome?.({
      status: upstreamResponse.status,
      payload: parsed,
      upstreamPolicy,
      headers: upstreamResponse.headers,
    });
  }
  if (affinityStateNotFound) {
    return {
      affinityDiscoveryNext: true,
      errorPayload: parsed,
    };
  }
  throwIfTotalDeadlineExpired("upstream total deadline expired during non-stream inspection");

  recordInspectedResponseForSample(
    monitor,
    reasoningSample,
    reasoning,
    upstreamPolicy ? false : matched,
    "non-stream",
  );
  setRequestTrackingOutcome(requestTracking, "inspected");

  if (upstreamPolicy) {
    recordUpstreamPolicyTrigger(monitor, upstreamPolicy.trigger);
    const retryState = getUpstreamPolicyRetryState(upstreamPolicy, requestTracking);
    const retryDelay = resolveUpstreamPolicyRetryDelay(
      upstreamPolicy,
      upstreamResponse,
      retryState.used,
    );
    const retryRequested = actionRequestsRetry(upstreamPolicy.action);
    const totalDeadlineRemainingMs = Number.isFinite(requestTracking?.total_deadline_at_ms)
      ? requestTracking.total_deadline_at_ms - Date.now()
      : Number.POSITIVE_INFINITY;
    const canPolicyRetry =
      retryRequested &&
      retryDelay.delayAllowed &&
      retryDelay.retryDelayMs <= totalDeadlineRemainingMs &&
      retryState.remaining > 0;
    reasoningSample.policy_trigger = upstreamPolicy.trigger;
    reasoningSample.policy_action = upstreamPolicy.action;
    reasoningSample.retry_budget_used = retryState.used;
    reasoningSample.retry_trigger = canPolicyRetry ? upstreamPolicy.trigger : null;
    reasoningSample.retry_delay_ms = canPolicyRetry ? retryDelay.retryDelayMs : null;
    reasoningSample.retry_after_raw = retryDelay.retryAfterRaw;
    reasoningSample.retry_after_ms = retryDelay.retryAfterMs;
    reasoningSample.retry_budget_remaining = retryState.remaining;
    if (config.log_match && !canPolicyRetry) {
      const action = actionExhaustsTo502(upstreamPolicy.action)
        ? "return_status_502"
        : "pass_through";
      const logPrefix = getUpstreamPolicyLogPrefix(upstreamPolicy.trigger);
      logger(
        `[${logPrefix}] non-stream path=${pathname} status=${upstreamResponse.status} action=${action}`,
      );
    }
    if (canPolicyRetry) {
      return {
        policyRetry: true,
        upstreamPolicy,
        errorPayload: parsed,
        upstream_error_content: buildInterceptErrorContentPreview(
          bodyBuffer,
          upstreamResponse.headers.get("content-type"),
        ),
        retryDelayMs: retryDelay.retryDelayMs,
        retryRemaining: retryState.remaining,
      };
    }
    if (actionExhaustsTo502(upstreamPolicy.action)) {
      finalizeModelInsights(monitor, pathname, modelContext, parsed);
      const policyErrorBody = buildUpstreamPolicyErrorBody(upstreamPolicy, requestTracking);
      throwIfTotalDeadlineExpired("upstream total deadline expired before policy 502 forwarding");
      recordUpstreamPolicyOutcome(monitor, upstreamPolicy.trigger, "return_502");
      recordBlockedResponse(monitor, "non-stream", "error_retry");
      res.writeHead(502, {
        "content-type": "application/json; charset=utf-8",
        "x-codex-retry-gateway-reason": upstreamPolicy.reasonHeader,
      });
      markReasoningSampleClientHeadersSent(reasoningSample);
      markReasoningSampleClientWrite(reasoningSample);
      res.end(policyErrorBody);
      completeReasoningBehaviorSample({
        runtime,
        sample: reasoningSample,
        structure: structureAccumulator,
        modelContext,
        finalAction: `${upstreamPolicy.trigger}_returned_502`,
        clientHttpStatus: 502,
        matchedCurrentRule: false,
        blockedByGateway: true,
        failureSummary: buildFailureSummary(null, parsed),
        upstreamErrorContent: buildInterceptErrorContentPreview(
          bodyBuffer,
          upstreamResponse.headers.get("content-type"),
        ),
      });
      return { handled: true };
    }
    const policyPassThroughBody = requestTracking?.strip_encrypted_reasoning_response
      ? stripEncryptedContentFromBodyBuffer(bodyBuffer)
      : bodyBuffer;
    finalizeModelInsights(monitor, pathname, modelContext, parsed);
    copyHeadersToClient(upstreamResponse.headers, res, {
      stripSetCookie: stripProviderPoolSetCookie,
    });
    throwIfTotalDeadlineExpired("upstream total deadline expired before policy pass-through forwarding");
    recordUpstreamPolicyOutcome(monitor, upstreamPolicy.trigger, "pass_through");
    res.writeHead(upstreamResponse.status);
    markReasoningSampleClientHeadersSent(reasoningSample);
    if (policyPassThroughBody.length > 0) {
      markReasoningSampleClientWrite(reasoningSample);
    }
    res.end(policyPassThroughBody);
    completeReasoningBehaviorSample({
      runtime,
      sample: reasoningSample,
      structure: structureAccumulator,
      modelContext,
      finalAction: `${upstreamPolicy.trigger}_passed_through`,
      clientHttpStatus: upstreamResponse.status,
      matchedCurrentRule: false,
      blockedByGateway: false,
      failureSummary: buildFailureSummary(null, parsed),
    });
    return { handled: true };
  }

  if (matched) {
    const shouldIntercept = config.intercept_non_streaming !== false;
    const canGuardRetry = shouldIntercept && requestTracking?.guardRetryRemaining > 0;
    if (config.log_match) {
      const action = !shouldIntercept
        ? "observe_only"
        : canGuardRetry
          ? `internal_retry remaining=${requestTracking.guardRetryRemaining}`
          : `return_status_${config.non_stream_status_code}`;
      logger(`[match] non-stream path=${pathname} ${ruleMatch.reasonForLog} action=${action} mode=${ruleMatch.mode}`);
    }
    if (shouldIntercept) {
      finalizeModelInsights(
        monitor,
        pathname,
        modelContext,
        upstreamResponse.status >= 400 ? parsed : null,
      );
      if (canGuardRetry) {
        throwIfTotalDeadlineExpired("upstream total deadline expired before reasoning retry");
        recordBlockedResponse(monitor, "non-stream", "reasoning");
        return { guardRetry: true };
      }
      const blockedBody = buildBlockedBody(pathname, ruleMatch.blockedReasoning, config.non_stream_status_code);
      throwIfTotalDeadlineExpired("upstream total deadline expired before reasoning block forwarding");
      recordBlockedResponse(monitor, "non-stream", "reasoning");
      res.writeHead(config.non_stream_status_code, {
        "content-type": "application/json; charset=utf-8",
        "x-codex-retry-gateway-reason": "reasoning-guard-triggered",
      });
      markReasoningSampleClientHeadersSent(reasoningSample);
      markReasoningSampleClientWrite(reasoningSample);
      res.end(blockedBody);
      completeReasoningBehaviorSample({
        runtime,
        sample: reasoningSample,
        structure: structureAccumulator,
        modelContext,
        finalAction: "blocked",
        clientHttpStatus: config.non_stream_status_code,
        matchedCurrentRule: true,
        blockedByGateway: true,
      });
      return { handled: true };
    }
  }

  const finalBody = requestTracking?.strip_encrypted_reasoning_response
    ? stripEncryptedContentFromBodyBuffer(bodyBuffer)
    : bodyBuffer;
  finalizeModelInsights(
    monitor,
    pathname,
    modelContext,
    upstreamResponse.status >= 400 ? parsed : null,
  );
  if (
    upstreamResponse.status >= 200 &&
    upstreamResponse.status < 300 &&
    isSuccessfulResponsesNonStreamPayload(parsed) &&
    !requestTracking?.client_disconnect_signal?.aborted
  ) {
    onProviderPoolAffinitySuccess?.(modelContext.responseId);
  }
  copyHeadersToClient(upstreamResponse.headers, res, {
    stripSetCookie: stripProviderPoolSetCookie,
  });
  throwIfTotalDeadlineExpired("upstream total deadline expired before non-stream forwarding");
  res.writeHead(upstreamResponse.status);
  markReasoningSampleClientHeadersSent(reasoningSample);
  if (finalBody.length > 0) {
    markReasoningSampleClientWrite(reasoningSample);
  }
  res.end(finalBody);
  if (matched) {
    completeReasoningBehaviorSample({
      runtime,
      sample: reasoningSample,
      structure: structureAccumulator,
      modelContext,
      finalAction: "observe_only",
      clientHttpStatus: upstreamResponse.status,
      matchedCurrentRule: true,
      blockedByGateway: false,
    });
  } else {
    if (upstreamResponse.status < 400) {
      recordContinuationRecoverySuccess(monitor, requestTracking);
    }
    completeReasoningBehaviorSample({
      runtime,
      sample: reasoningSample,
      structure: structureAccumulator,
      modelContext,
      finalAction: "passed",
      clientHttpStatus: upstreamResponse.status,
      matchedCurrentRule: false,
      blockedByGateway: false,
    });
  }
  return { handled: true };
}

async function handleStreaming({
  runtime,
  config,
  logger,
  monitor,
  pathname,
  requestTracking,
  modelContext,
  reasoningSample,
  structureAccumulator,
  upstreamResponse,
  res,
  abortController,
  latencyGuard,
  onProviderPoolUpstreamOutcome = null,
  onProviderPoolTransportFailure = null,
  canProviderPoolSwitch = null,
  isProviderPoolAffinityStateNotFoundPayload = null,
  providerPoolAffinityDiscovery = false,
  preserveProviderPoolAffinityPreviousResponseId = false,
  onProviderPoolAffinitySuccess = null,
  stripProviderPoolSetCookie = false,
}) {
  const streamAction = normalizeStreamAction(config.stream_action);
  const reasoningRulesDisabled =
    normalizeInterceptRuleMode(config.intercept_rule_mode) === INTERCEPT_RULE_MODE_NONE;
  const inspectionProtectionEnabled =
    !reasoningRulesDisabled && config.intercept_streaming !== false;
  const strict502Mode =
    !reasoningRulesDisabled && streamAction !== STREAM_ACTION_DISCONNECT;
  const capacityAction = normalizeUpstreamErrorAction(
    config?.capacity_error_action,
    DEFAULT_CONFIG.capacity_error_action,
  );
  const capacityResponseControlRequired =
    actionRequestsRetry(capacityAction) || actionExhaustsTo502(capacityAction);
  const errorMessageRetry = normalizeRetryPolicyConfig(
    config?.error_message_retry,
    DEFAULT_CONFIG.error_message_retry,
    "error_message_retry",
  );
  const errorMessageResponseControlRequired =
    errorMessageRetry.enabled && errorMessageRetry.max_retries > 0;
  const deferClientForwarding =
    (reasoningRulesDisabled && Boolean(config.latency_guard?.enabled)) ||
    (!strict502Mode && (capacityResponseControlRequired || errorMessageResponseControlRequired)) ||
    providerPoolAffinityDiscovery ||
    Boolean(canProviderPoolSwitch?.());
  const parseAsSse = isSseContentType(upstreamResponse.headers.get("content-type"));
  const reader = upstreamResponse.body.getReader();
  const sseState = createSseInspectionState(parseAsSse);

  let wroteAnyChunk = false;
  let observedReasoning = null;
  let inspectedRecorded = false;
  let sampleRecorded = false;
  let observedMatchedRule = false;
  let observedOnlyMatchedRule = false;
  let observedCapacityPayload = null;
  let observedErrorMessagePayload = null;
  const affinitySseTerminalState = createResponsesSseTerminalState();
  let affinityDiscoveryInspectionOpen = providerPoolAffinityDiscovery;
  const bufferedChunks = [];
  let bufferedBytes = 0;

  const observeProviderPoolAffinityStreamPayload = (payload) => {
    observeResponsesSseTerminalPayload(affinitySseTerminalState, payload);
  };

  const throwIfTotalDeadlineExpired = (message) => {
    if (latencyGuard?.expireTotalDeadlineIfNeeded({ overrideExisting: true })) {
      throw new Error(message);
    }
  };

  const throwIfFirstProgressDeadlineExpired = (message) => {
    if (latencyGuard?.expireFirstProgressDeadlineIfNeeded()) {
      throw new Error(message);
    }
  };

  const finishReasoningSample = (options = {}) => {
    if (sampleRecorded) {
      return;
    }
    sampleRecorded = true;
    completeReasoningBehaviorSample({
      runtime,
      sample: reasoningSample,
      structure: structureAccumulator,
      modelContext,
      finalAction: options.finalAction || "passed",
      clientHttpStatus: options.clientHttpStatus ?? null,
      matchedCurrentRule: Boolean(options.matchedCurrentRule),
      blockedByGateway: Boolean(options.blockedByGateway),
      failureSummary: options.failureSummary || null,
      upstreamErrorContent: options.upstreamErrorContent || null,
    });
  };

  const handleInspectionLimitExceeded = async (inspectionLimitError) => {
    if (!inspectedRecorded) {
      recordInspectedResponseForSample(
        monitor,
        reasoningSample,
        observedReasoning,
        false,
        "stream",
      );
      inspectedRecorded = true;
    }
    setRequestTrackingOutcome(requestTracking, "inspected");
    recordBlockedResponse(monitor, "stream", "inspection_limit");
    abortController.abort();
    await settleUpstreamStreamReaderCancel(reader);
    finalizeModelInsights(monitor, pathname, modelContext);
    if (!res.headersSent && !wroteAnyChunk) {
      res.writeHead(502, {
        "content-type": "application/json; charset=utf-8",
        "x-codex-retry-gateway-reason": "response-inspection-limit-exceeded",
      });
      markReasoningSampleClientHeadersSent(reasoningSample);
      markReasoningSampleClientWrite(reasoningSample);
      res.end(
        buildResponseInspectionLimitBody(
          pathname,
          PRE_PROGRESS_BUFFER_LIMIT_BYTES,
        ),
      );
      finishReasoningSample({
        finalAction: "response_inspection_limit_exceeded",
        clientHttpStatus: 502,
        matchedCurrentRule: false,
        blockedByGateway: true,
        failureSummary: buildFailureSummary(inspectionLimitError),
      });
    } else {
      res.destroy();
      finishReasoningSample({
        finalAction: "response_inspection_limit_disconnected_after_forward",
        clientHttpStatus: null,
        matchedCurrentRule: false,
        blockedByGateway: true,
        failureSummary: buildFailureSummary(inspectionLimitError),
      });
    }
    return { handled: true };
  };

  const ensureClientHeaders = (options = {}) => {
    if (res.headersSent) {
      throwIfTotalDeadlineExpired("upstream total deadline expired before client forwarding");
      if (options.enforceFirstProgressDeadline) {
        throwIfFirstProgressDeadlineExpired(
          "upstream first progress deadline expired before client forwarding",
        );
      }
      return;
    }
    copyHeadersToClient(upstreamResponse.headers, res, {
      stripSetCookie: stripProviderPoolSetCookie,
    });
    throwIfTotalDeadlineExpired("upstream total deadline expired before client forwarding");
    if (options.enforceFirstProgressDeadline) {
      throwIfFirstProgressDeadlineExpired(
        "upstream first progress deadline expired before client forwarding",
      );
    }
    res.writeHead(upstreamResponse.status);
    markReasoningSampleClientHeadersSent(reasoningSample);
  };

  const writeClientChunk = (chunk) => {
    ensureClientHeaders();
    wroteAnyChunk = true;
    markReasoningSampleClientWrite(reasoningSample);
    res.write(chunk);
  };

  const flushBufferedChunksToClient = (options = {}) => {
    ensureClientHeaders(options);
    for (const chunk of bufferedChunks.splice(0)) {
      writeClientChunk(chunk);
    }
    bufferedBytes = 0;
  };

  const handleStreamingErrorPolicy = (errorPayload) => {
    const upstreamPolicy = classifyUpstreamErrorPolicy(
      config,
      upstreamResponse,
      errorPayload,
      null,
    );
    onProviderPoolUpstreamOutcome?.({
      status: upstreamResponse.status,
      payload: errorPayload,
      upstreamPolicy,
      headers: upstreamResponse.headers,
    });
    if (!["capacity", "error_message"].includes(upstreamPolicy?.trigger)) {
      return null;
    }
    if (!inspectedRecorded) {
      recordInspectedResponseForSample(
        monitor,
        reasoningSample,
        observedReasoning,
        false,
        "stream",
      );
      inspectedRecorded = true;
    }
    setRequestTrackingOutcome(requestTracking, "inspected");
    recordUpstreamPolicyTrigger(monitor, upstreamPolicy.trigger);
    const retryState = getUpstreamPolicyRetryState(upstreamPolicy, requestTracking);
    const retryDelay = resolveUpstreamPolicyRetryDelay(
      upstreamPolicy,
      upstreamResponse,
      retryState.used,
    );
    const responseControlAvailable = !res.headersSent && !wroteAnyChunk;
    const totalDeadlineRemainingMs = Number.isFinite(requestTracking?.total_deadline_at_ms)
      ? requestTracking.total_deadline_at_ms - Date.now()
      : Number.POSITIVE_INFINITY;
    const canPolicyRetry =
      actionRequestsRetry(upstreamPolicy.action) &&
      responseControlAvailable &&
      retryDelay.delayAllowed &&
      retryDelay.retryDelayMs <= totalDeadlineRemainingMs &&
      retryState.remaining > 0;
    reasoningSample.policy_trigger = upstreamPolicy.trigger;
    reasoningSample.policy_action = upstreamPolicy.action;
    reasoningSample.retry_budget_used = retryState.used;
    reasoningSample.retry_trigger = canPolicyRetry ? upstreamPolicy.trigger : null;
    reasoningSample.retry_delay_ms = canPolicyRetry ? retryDelay.retryDelayMs : null;
    reasoningSample.retry_after_raw = retryDelay.retryAfterRaw;
    reasoningSample.retry_after_ms = retryDelay.retryAfterMs;
    reasoningSample.retry_budget_remaining = retryState.remaining;

    if (config.log_match && !canPolicyRetry) {
      const action = actionExhaustsTo502(upstreamPolicy.action) && responseControlAvailable
        ? "return_status_502"
        : "pass_through";
      logger(
        `[${getUpstreamPolicyLogPrefix(upstreamPolicy.trigger)}] stream path=${pathname} status=${upstreamResponse.status} action=${action}`,
      );
    }
    if (canPolicyRetry) {
      return {
        policyRetry: true,
        upstreamPolicy,
        errorPayload,
        upstream_error_content: buildInterceptErrorStreamContentPreview(
          upstreamResponse.headers.get("content-type"),
          errorPayload,
        ),
        retryDelayMs: retryDelay.retryDelayMs,
        retryRemaining: retryState.remaining,
        streamKind: "stream",
      };
    }
    if (actionExhaustsTo502(upstreamPolicy.action) && responseControlAvailable) {
      finalizeModelInsights(monitor, pathname, modelContext, errorPayload);
      recordUpstreamPolicyOutcome(monitor, upstreamPolicy.trigger, "return_502");
      recordBlockedResponse(monitor, "stream", "error_retry");
      res.writeHead(502, {
        "content-type": "application/json; charset=utf-8",
        "x-codex-retry-gateway-reason": upstreamPolicy.reasonHeader,
      });
      markReasoningSampleClientHeadersSent(reasoningSample);
      markReasoningSampleClientWrite(reasoningSample);
      res.end(buildUpstreamPolicyErrorBody(upstreamPolicy, requestTracking));
      finishReasoningSample({
        finalAction: `${upstreamPolicy.trigger}_returned_502`,
        clientHttpStatus: 502,
        matchedCurrentRule: false,
        blockedByGateway: true,
        failureSummary: buildFailureSummary(null, errorPayload),
        upstreamErrorContent: buildInterceptErrorStreamContentPreview(
          upstreamResponse.headers.get("content-type"),
          errorPayload,
        ),
      });
      return { handled: true };
    }

    recordUpstreamPolicyOutcome(monitor, upstreamPolicy.trigger, "pass_through");
    finalizeModelInsights(monitor, pathname, modelContext, errorPayload);
    if (strict502Mode && responseControlAvailable) {
      const rawFinalBody = buildContinuationRecoveryFoldedBody(
        requestTracking,
        Buffer.concat(bufferedChunks),
      );
      const finalBody = requestTracking?.strip_encrypted_reasoning_response
        ? stripEncryptedContentFromSseBody(rawFinalBody)
        : rawFinalBody;
      ensureClientHeaders();
      if (finalBody.length > 0) {
        markReasoningSampleClientWrite(reasoningSample);
      }
      res.end(finalBody);
    } else {
      if (bufferedChunks.length > 0) {
        flushBufferedChunksToClient();
      } else {
        ensureClientHeaders();
      }
      res.end();
    }
    finishReasoningSample({
      finalAction: `${upstreamPolicy.trigger}_passed_through`,
      clientHttpStatus: upstreamResponse.status,
      matchedCurrentRule: false,
      blockedByGateway: false,
      failureSummary: buildFailureSummary(null, errorPayload),
    });
    return { handled: true };
  };

  if (!strict502Mode && !deferClientForwarding) {
    ensureClientHeaders();
  }

  while (true) {
    let readResult;
    try {
      readResult = await reader.read();
    } catch (error) {
      if (requestTracking?.client_disconnect_signal?.aborted) {
        await settleUpstreamStreamReaderCancel(reader);
        if (!inspectedRecorded) {
          recordInspectedResponseForSample(
            monitor,
            reasoningSample,
            observedReasoning,
            observedMatchedRule,
            "stream",
          );
          inspectedRecorded = true;
        }
        setRequestTrackingOutcome(requestTracking, "inspected");
        finalizeModelInsights(monitor, pathname, modelContext);
        finishReasoningSample({
          finalAction: "client_disconnected",
          clientHttpStatus: null,
          matchedCurrentRule: observedMatchedRule,
          failureSummary: buildFailureSummary(error),
        });
        return;
      }
      throwIfTotalDeadlineExpired("upstream total deadline expired before stream error handling");
      if (latencyGuard?.expireFirstProgressDeadlineIfNeeded()) {
        throw error;
      }
      if (latencyGuard?.timeoutPhase) {
        throw error;
      }
      if (isExpectedStreamTermination(error)) {
        await settleUpstreamStreamReaderCancel(reader);
        onProviderPoolTransportFailure?.();
        if (
          !res.headersSent &&
          !wroteAnyChunk &&
          canProviderPoolSwitch?.()
        ) {
          return { providerSwitch: true, error };
        }
        reasoningSample.upstream_stream_terminated = true;
        if (!inspectedRecorded) {
          recordInspectedResponseForSample(
            monitor,
            reasoningSample,
            observedReasoning,
            observedMatchedRule,
            "stream",
          );
          inspectedRecorded = true;
        }
        setRequestTrackingOutcome(requestTracking, "inspected");
        finalizeModelInsights(monitor, pathname, modelContext);
        if (strict502Mode) {
          logger?.(`[stream] upstream terminated before completion path=${pathname} action=status_502`);
          const terminatedBody = buildGatewayErrorBody("upstream stream terminated before completion");
          throwIfTotalDeadlineExpired(
            "upstream total deadline expired during stream termination preparation",
          );
          throwIfFirstProgressDeadlineExpired(
            "upstream first progress deadline expired during stream termination preparation",
          );
          res.writeHead(502, { "content-type": "application/json; charset=utf-8" });
          markReasoningSampleClientHeadersSent(reasoningSample);
          markReasoningSampleClientWrite(reasoningSample);
          res.end(terminatedBody);
          finishReasoningSample({
            finalAction: "upstream_stream_terminated",
            clientHttpStatus: 502,
            matchedCurrentRule: observedMatchedRule,
            failureSummary: buildFailureSummary(error),
          });
        } else {
          if (bufferedChunks.length > 0) {
            flushBufferedChunksToClient({
              enforceFirstProgressDeadline: true,
            });
          } else {
            ensureClientHeaders({ enforceFirstProgressDeadline: true });
          }
          res.end();
          finishReasoningSample({
            finalAction: "upstream_stream_terminated",
            clientHttpStatus: upstreamResponse.status,
            matchedCurrentRule: observedMatchedRule,
            failureSummary: buildFailureSummary(error),
          });
        }
        return;
      }
      throw error;
    }

    const { done, value } = readResult;
    if (done) {
      if (latencyGuard?.expireTotalDeadlineIfNeeded({ overrideExisting: true })) {
        throw new Error("upstream total deadline expired before stream completion");
      }
      const finalPayloadAtMs = Date.now();
      let eofHasMeaningfulProgress = false;
      for (const payload of flushSsePayloads(sseState, { endOfStream: true })) {
        observeProviderPoolAffinityStreamPayload(payload);
        applyPayloadModelSignals(modelContext, payload, {
          fromStream: true,
          fromFinalResponse: payload?.type === "response.completed",
        });
        applyParsedUsageToReasoningSample(reasoningSample, payload);
        applyStructureSignalsFromPayload(payload, structureAccumulator, { fromStream: true });
        const affinityStateNotFound =
          isProviderPoolAffinityStateNotFoundPayload?.(payload) === true;
        if (
          affinityDiscoveryInspectionOpen &&
          affinityStateNotFound &&
          !res.headersSent &&
          !wroteAnyChunk
        ) {
          return {
            affinityDiscoveryNext: true,
            errorPayload: payload,
          };
        }
        const providerPoolPolicy = !affinityStateNotFound && extractProviderPoolErrorEnvelope(payload)
          ? classifyUpstreamErrorPolicy(
              config,
              upstreamResponse,
              payload,
              null,
            )
          : null;
        if (providerPoolPolicy) {
          onProviderPoolUpstreamOutcome?.({
            status: upstreamResponse.status,
            payload,
            upstreamPolicy: providerPoolPolicy,
            headers: upstreamResponse.headers,
          });
          if (
            !res.headersSent &&
            !wroteAnyChunk &&
            canProviderPoolSwitch?.({
              status: upstreamResponse.status,
              payload,
              upstreamPolicy: providerPoolPolicy,
            })
          ) {
            return {
              providerSwitch: true,
              errorPayload: payload,
              upstreamPolicy: providerPoolPolicy,
            };
          }
        }
        if (payloadHasVisibleContent(payload)) {
          markReasoningSampleFirstContent(reasoningSample, finalPayloadAtMs);
        }
        if (payloadHasMeaningfulProgress(payload)) {
          eofHasMeaningfulProgress = true;
          if (!latencyGuard?.markFirstProgress()) {
            throw new Error("upstream first progress deadline expired at stream EOF");
          }
          markReasoningSampleFirstProgress(reasoningSample, finalPayloadAtMs);
        }
        const finalPayloadReasoning = extractReasoningTokens(payload);
        if (Number.isInteger(finalPayloadReasoning)) {
          observedReasoning = finalPayloadReasoning;
        }
        if (!observedCapacityPayload && isUpstreamCapacitySsePayload(payload)) {
          observedCapacityPayload = payload;
        } else if (
          !observedErrorMessagePayload &&
          isStructuredErrorMessageSsePayload(payload)
        ) {
          observedErrorMessagePayload = payload;
        }
      }
      if (!eofHasMeaningfulProgress && !latencyGuard?.endFirstProgressWindow()) {
        throw new Error("upstream first progress deadline expired before stream completion");
      }
      const observedErrorPayload = observedCapacityPayload || observedErrorMessagePayload;
      if (observedErrorPayload) {
        return handleStreamingErrorPolicy(observedErrorPayload);
      }
      const successfulResponsesStream = isResponsesPath(pathname)
        ? isCleanSuccessfulResponsesSse({
            status: upstreamResponse.status,
            terminalState: affinitySseTerminalState,
            inspectionState: sseState,
            clientAborted: requestTracking?.client_disconnect_signal?.aborted,
          })
        : null;
      onProviderPoolUpstreamOutcome?.({
        status: upstreamResponse.status,
        payload: null,
        upstreamPolicy: null,
        headers: upstreamResponse.headers,
        successfulResponse: successfulResponsesStream,
      });
      const finalRuleMatch = buildInterceptRuleMatch(
        config,
        observedReasoning,
        reasoningSample,
        structureAccumulator,
      );
      applyInterceptExemptionToSample(reasoningSample, finalRuleMatch);
      throwIfTotalDeadlineExpired("upstream total deadline expired during stream completion");
      if (!inspectedRecorded && finalRuleMatch.matched) {
        recordInspectedResponseForSample(
          monitor,
          reasoningSample,
          observedReasoning,
          true,
          "stream",
        );
        inspectedRecorded = true;
        setRequestTrackingOutcome(requestTracking, "inspected");
        const shouldIntercept = config.intercept_streaming !== false;
        const canReturnBlockedStatus = strict502Mode;
        const mustDisconnectAfterForward =
          shouldIntercept &&
          streamAction === STREAM_ACTION_DISCONNECT &&
          (res.headersSent || wroteAnyChunk);
        const canContinuationRecover =
          streamAction === STREAM_ACTION_CONTINUATION_RECOVERY &&
          finalRuleMatch.mode === INTERCEPT_RULE_MODE_REASONING_TOKENS &&
          shouldIntercept &&
          canReturnBlockedStatus &&
          !preserveProviderPoolAffinityPreviousResponseId &&
          requestTracking?.request_kind !== REQUEST_KIND_CONTEXT_COMPACTION &&
          isResponsesPath(pathname) &&
          requestTracking?.guardRetryRemaining > 0;
        const canGuardRetry =
          shouldIntercept &&
          canReturnBlockedStatus &&
          !canContinuationRecover &&
          requestTracking?.guardRetryRemaining > 0;
        if (config.log_match) {
          const action = !shouldIntercept
            ? "observe_only"
            : mustDisconnectAfterForward
              ? "disconnect"
              : !canReturnBlockedStatus
                ? "observe_only"
                : canContinuationRecover
              ? `continuation_recovery remaining=${requestTracking.guardRetryRemaining}`
              : canGuardRetry
              ? `internal_retry remaining=${requestTracking.guardRetryRemaining}`
              : `return_status_${config.non_stream_status_code}`;
          logger(
            `[match] stream path=${pathname} ${finalRuleMatch.reasonForLog} action=${action} mode=${finalRuleMatch.mode}`,
          );
        }
        observedMatchedRule = true;
        if (shouldIntercept && canReturnBlockedStatus) {
          recordBlockedResponse(monitor, "stream", "reasoning");
          finalizeModelInsights(monitor, pathname, modelContext);
          if (canContinuationRecover) {
            appendContinuationRecoveryFoldRound(requestTracking, Buffer.concat(bufferedChunks));
            const continuationRequest = buildContinuationRecoveryRequestBody(
              config,
              requestTracking?.continuation_recovery_base_request_json ?? requestTracking?.requestJson,
            );
            return {
              continuationRecovery: true,
              requestBody: continuationRequest.requestBody,
              requestJson: continuationRequest.requestJson,
            };
          }
          if (canGuardRetry) {
            return { guardRetry: true };
          }
          const blockedBody = buildBlockedBody(
            pathname,
            finalRuleMatch.blockedReasoning,
            config.non_stream_status_code,
          );
          throwIfTotalDeadlineExpired("upstream total deadline expired before stream block response");
          res.writeHead(config.non_stream_status_code, {
            "content-type": "application/json; charset=utf-8",
            "x-codex-retry-gateway-reason": "reasoning-guard-triggered",
          });
          markReasoningSampleClientHeadersSent(reasoningSample);
          markReasoningSampleClientWrite(reasoningSample);
          res.end(blockedBody);
          finishReasoningSample({
            finalAction: "blocked",
            clientHttpStatus: config.non_stream_status_code,
            matchedCurrentRule: true,
            blockedByGateway: true,
          });
          return { handled: true };
        }
        if (mustDisconnectAfterForward) {
          recordBlockedResponse(monitor, "stream", "reasoning");
          abortController.abort();
          await settleUpstreamStreamReaderCancel(reader);
          finalizeModelInsights(monitor, pathname, modelContext);
          res.destroy();
          finishReasoningSample({
            finalAction: "disconnect",
            clientHttpStatus: null,
            matchedCurrentRule: true,
            blockedByGateway: true,
          });
          return { handled: true };
        }
        observedOnlyMatchedRule = true;
      }
      if (!inspectedRecorded) {
        recordInspectedResponseForSample(
          monitor,
          reasoningSample,
          observedReasoning,
          observedMatchedRule,
          "stream",
        );
        inspectedRecorded = true;
      }
      setRequestTrackingOutcome(requestTracking, "inspected");
      finalizeModelInsights(monitor, pathname, modelContext);
      if (successfulResponsesStream === true) {
        onProviderPoolAffinitySuccess?.(modelContext.responseId);
      }
      if (strict502Mode) {
        const rawFinalBody = buildContinuationRecoveryFoldedBody(
          requestTracking,
          Buffer.concat(bufferedChunks),
        );
        const finalBody = requestTracking?.strip_encrypted_reasoning_response
          ? stripEncryptedContentFromSseBody(rawFinalBody)
          : rawFinalBody;
        ensureClientHeaders();
        if (finalBody.length > 0) {
          markReasoningSampleClientWrite(reasoningSample);
        }
        res.end(finalBody);
      } else {
        if (bufferedChunks.length > 0) {
          flushBufferedChunksToClient();
        } else {
          ensureClientHeaders();
        }
        res.end();
      }
      if (!observedOnlyMatchedRule && upstreamResponse.status < 400) {
        recordContinuationRecoverySuccess(monitor, requestTracking);
      }
      finishReasoningSample({
        finalAction: observedOnlyMatchedRule ? "observe_only" : "passed",
        clientHttpStatus: upstreamResponse.status,
        matchedCurrentRule: observedMatchedRule,
        blockedByGateway: false,
      });
      return;
    }

    const nowMs = Date.now();
    if (latencyGuard?.expireTotalDeadlineIfNeeded({ overrideExisting: true })) {
      throw new Error("upstream total deadline expired before stream chunk processing");
    }
    const chunkBuffer = Buffer.from(value);
    if (
      affinityDiscoveryInspectionOpen &&
      !res.headersSent &&
      !wroteAnyChunk &&
      bufferedBytes + chunkBuffer.length > PRE_PROGRESS_BUFFER_LIMIT_BYTES
    ) {
      affinityDiscoveryInspectionOpen = false;
    }
    markReasoningSampleFirstChunk(reasoningSample, nowMs);
    markReasoningSampleFinalChunk(reasoningSample, nowMs);
    const inspectedChunk = inspectSseChunk(sseState, value);
    const { reasoning, payloads, oversizedEvent } = inspectedChunk;
    const inspectionLimitError =
      oversizedEvent && (sseState.sse_like || inspectedChunk.oversizedSseCandidate)
      ? createResponseInspectionLimitError(PRE_PROGRESS_BUFFER_LIMIT_BYTES)
      : null;
    if (inspectionLimitError) {
      reasoningSample.failure_summary = buildFailureSummary(inspectionLimitError);
    }
    if (inspectionLimitError && inspectionProtectionEnabled) {
      return handleInspectionLimitExceeded(inspectionLimitError);
    }
    throwIfTotalDeadlineExpired("upstream total deadline expired during stream chunk processing");
    if (latencyGuard?.expireFirstProgressDeadlineIfNeeded()) {
      throw new Error("upstream first progress deadline expired before stream chunk processing");
    }
    const sseDetectionPending =
      !sseState.sse_like &&
      sseState.sse_candidate;
    const chunkContainsOnlyBom =
      inspectedChunk.bomRemoved &&
      !sseState.sse_like &&
      !inspectedChunk.unrecognizedEvent &&
      payloads.length === 0 &&
      sseState.buffer.length === 0;
    let chunkHasMeaningfulProgress =
      !sseState.sse_like &&
      !chunkContainsOnlyBom &&
      (inspectedChunk.unrecognizedEvent || !sseDetectionPending) &&
      chunkBuffer.length > 0;
    if (chunkHasMeaningfulProgress) {
      if (!latencyGuard?.markFirstProgress()) {
        throw new Error("upstream first progress deadline expired before plain stream progress");
      }
      markReasoningSampleFirstContent(reasoningSample, nowMs);
      markReasoningSampleFirstProgress(reasoningSample, nowMs);
    }
    for (const payload of payloads) {
      observeProviderPoolAffinityStreamPayload(payload);
      applyPayloadModelSignals(modelContext, payload, {
        fromStream: true,
        fromFinalResponse: payload?.type === "response.completed",
      });
      applyParsedUsageToReasoningSample(reasoningSample, payload);
      applyStructureSignalsFromPayload(payload, structureAccumulator, { fromStream: true });
      const affinityStateNotFound =
        isProviderPoolAffinityStateNotFoundPayload?.(payload) === true;
      if (
        affinityDiscoveryInspectionOpen &&
        affinityStateNotFound &&
        !res.headersSent &&
        !wroteAnyChunk
      ) {
        abortController.abort();
        await settleUpstreamStreamReaderCancel(reader);
        return {
          affinityDiscoveryNext: true,
          errorPayload: payload,
        };
      }
      const providerPoolPolicy = !affinityStateNotFound && extractProviderPoolErrorEnvelope(payload)
        ? classifyUpstreamErrorPolicy(
            config,
            upstreamResponse,
            payload,
            null,
          )
        : null;
      if (providerPoolPolicy) {
        onProviderPoolUpstreamOutcome?.({
          status: upstreamResponse.status,
          payload,
          upstreamPolicy: providerPoolPolicy,
          headers: upstreamResponse.headers,
        });
        if (
          !res.headersSent &&
          !wroteAnyChunk &&
          canProviderPoolSwitch?.({
            status: upstreamResponse.status,
            payload,
            upstreamPolicy: providerPoolPolicy,
          })
        ) {
          abortController.abort();
          await settleUpstreamStreamReaderCancel(reader);
          return {
            providerSwitch: true,
            errorPayload: payload,
            upstreamPolicy: providerPoolPolicy,
          };
        }
      }
      if (payloadHasVisibleContent(payload)) {
        markReasoningSampleFirstContent(reasoningSample, nowMs);
      }
      if (payloadHasMeaningfulProgress(payload)) {
        if (!latencyGuard?.markFirstProgress()) {
          throw new Error("upstream first progress deadline expired before SSE progress");
        }
        chunkHasMeaningfulProgress = true;
        markReasoningSampleFirstProgress(reasoningSample, nowMs);
      }
      if (!observedCapacityPayload && isUpstreamCapacitySsePayload(payload)) {
        observedCapacityPayload = payload;
      } else if (
        !observedErrorMessagePayload &&
        isStructuredErrorMessageSsePayload(payload)
      ) {
        observedErrorMessagePayload = payload;
      }
    }
    if (Number.isInteger(reasoning)) {
      observedReasoning = reasoning;
    }
    const ruleMatch = buildInterceptRuleMatch(config, reasoning, reasoningSample, structureAccumulator);
    applyInterceptExemptionToSample(reasoningSample, ruleMatch);
    throwIfTotalDeadlineExpired("upstream total deadline expired during stream inspection");
    if (
      ruleMatch.mode === INTERCEPT_RULE_MODE_REASONING_TOKENS &&
      ruleMatch.matched
    ) {
      if (!inspectedRecorded) {
        recordInspectedResponseForSample(
          monitor,
          reasoningSample,
          reasoning,
          true,
          "stream",
        );
        inspectedRecorded = true;
      }
      setRequestTrackingOutcome(requestTracking, "inspected");
      const shouldIntercept = config.intercept_streaming !== false;
      const canReturnBlockedStatus = !res.headersSent && !wroteAnyChunk;
      const canContinuationRecover =
        streamAction === STREAM_ACTION_CONTINUATION_RECOVERY &&
        shouldIntercept &&
        canReturnBlockedStatus &&
        !preserveProviderPoolAffinityPreviousResponseId &&
        requestTracking?.request_kind !== REQUEST_KIND_CONTEXT_COMPACTION &&
        isResponsesPath(pathname) &&
        requestTracking?.guardRetryRemaining > 0;
      const canGuardRetry =
        shouldIntercept &&
        canReturnBlockedStatus &&
        !canContinuationRecover &&
        requestTracking?.guardRetryRemaining > 0;
      if (config.log_match) {
        const action = !shouldIntercept
          ? "observe_only"
          : canContinuationRecover
            ? `continuation_recovery remaining=${requestTracking.guardRetryRemaining}`
          : canGuardRetry
            ? `internal_retry remaining=${requestTracking.guardRetryRemaining}`
            : canReturnBlockedStatus
              ? `return_status_${config.non_stream_status_code}`
              : "disconnect";
        logger(`[match] stream path=${pathname} ${ruleMatch.reasonForLog} action=${action} mode=${ruleMatch.mode}`);
      }

      if (!shouldIntercept) {
        observedMatchedRule = true;
        observedOnlyMatchedRule = true;
        if (strict502Mode) {
          bufferedChunks.push(chunkBuffer);
        } else {
          writeClientChunk(chunkBuffer, nowMs);
        }
        continue;
      }

      recordBlockedResponse(monitor, "stream", "reasoning");
      if (canReturnBlockedStatus) {
        abortController.abort();
        await settleUpstreamStreamReaderCancel(reader);
        finalizeModelInsights(monitor, pathname, modelContext);
        if (canContinuationRecover) {
          appendContinuationRecoveryFoldRound(requestTracking, Buffer.concat([...bufferedChunks, chunkBuffer]));
          const continuationRequest = buildContinuationRecoveryRequestBody(
            config,
            requestTracking?.continuation_recovery_base_request_json ?? requestTracking?.requestJson,
          );
          return {
            continuationRecovery: true,
            requestBody: continuationRequest.requestBody,
            requestJson: continuationRequest.requestJson,
          };
        }
        if (canGuardRetry) {
          return { guardRetry: true };
        }
        const blockedBody = buildBlockedBody(pathname, ruleMatch.blockedReasoning, config.non_stream_status_code);
        throwIfTotalDeadlineExpired("upstream total deadline expired before stream block response");
        res.writeHead(config.non_stream_status_code, {
          "content-type": "application/json; charset=utf-8",
          "x-codex-retry-gateway-reason": "reasoning-guard-triggered",
        });
        markReasoningSampleClientHeadersSent(reasoningSample);
        markReasoningSampleClientWrite(reasoningSample);
        res.end(blockedBody);
        finishReasoningSample({
          finalAction: "blocked",
          clientHttpStatus: config.non_stream_status_code,
          matchedCurrentRule: true,
          blockedByGateway: true,
        });
      } else {
        abortController.abort();
        await settleUpstreamStreamReaderCancel(reader);
        res.socket?.destroy();
        finalizeModelInsights(monitor, pathname, modelContext);
        finishReasoningSample({
          finalAction: "disconnect",
          clientHttpStatus: null,
          matchedCurrentRule: true,
          blockedByGateway: true,
        });
      }
      return { handled: true };
    }

    if (
      providerPoolAffinityDiscovery &&
      !strict502Mode &&
      !reasoningSample.response_forwarding_started
    ) {
      const exceedsBufferLimit =
        bufferedBytes + chunkBuffer.length > PRE_PROGRESS_BUFFER_LIMIT_BYTES;
      if (exceedsBufferLimit) {
        if (bufferedChunks.length > 0) {
          flushBufferedChunksToClient();
        }
        writeClientChunk(chunkBuffer);
      } else {
        bufferedChunks.push(chunkBuffer);
        bufferedBytes += chunkBuffer.length;
      }
    } else if (strict502Mode) {
      bufferedChunks.push(chunkBuffer);
      bufferedBytes += chunkBuffer.length;
    } else if (deferClientForwarding && !reasoningSample.response_forwarding_started) {
      const exceedsBufferLimit =
        bufferedBytes + chunkBuffer.length > PRE_PROGRESS_BUFFER_LIMIT_BYTES;
      if (exceedsBufferLimit) {
        if (!chunkHasMeaningfulProgress) {
          reasoningSample.timeout_response_control_lost = true;
        }
        if (bufferedChunks.length > 0) {
          flushBufferedChunksToClient();
        }
        writeClientChunk(chunkBuffer);
      } else {
        bufferedChunks.push(chunkBuffer);
        bufferedBytes += chunkBuffer.length;
        if (chunkHasMeaningfulProgress) {
          flushBufferedChunksToClient();
        }
      }
    } else {
      writeClientChunk(chunkBuffer);
    }
  }
}

async function proxyRequest(runtime, req, res) {
  runtime.inflight_request_count = Math.max(0, Number(runtime.inflight_request_count) || 0) + 1;
  try {
    return await proxyRequestTracked(runtime, req, res);
  } finally {
    runtime.inflight_request_count = Math.max(0, runtime.inflight_request_count - 1);
  }
}

async function proxyRequestTracked(runtime, req, res) {
  const { logger } = runtime;
  let config = runtime.config;
  const incomingUrl = new URL(req.url, `http://${req.headers.host || "127.0.0.1"}`);
  const pathname = normalizePath(incomingUrl.pathname);
  const requestTracking = {
    outcome: null,
    req,
    continuation_recovery_attempted: false,
    continuation_recovery_success_recorded: false,
    continuation_recovery_base_request_json: null,
    upstream_policy_retry_attempts: Object.create(null),
  };
  const clientDisconnectController = new AbortController();
  const abortForClientDisconnect = () => {
    if (!res.writableEnded) {
      clientDisconnectController.abort();
    }
  };
  req.once("aborted", abortForClientDisconnect);
  res.once("close", abortForClientDisconnect);
  requestTracking.client_disconnect_signal = clientDisconnectController.signal;

  if (pathname === config.health_path) {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(
      JSON.stringify({
        ok: true,
        process_id: process.pid,
        listen: `${config.listen_host}:${config.listen_port}`,
        upstream_base_url: config.upstream_base_url,
        ui_path: UI_PATH,
      }),
    );
    return;
  }

  if (await handleManagementRequest(runtime, req, res, incomingUrl)) {
    return;
  }

  if (config.provider_pool?.enabled && !isProviderPoolSupportedPath(pathname)) {
    throw createProviderPoolDispatchError(
      `provider pool does not support endpoint ${pathname}`,
      "provider_pool_endpoint_unsupported",
      404,
    );
  }

  req.__codexRetryGatewayProxyTracked = true;
  requestTracking.gateway_request_id = nextGatewayRequestId(runtime.reasoningBehavior);
  requestTracking.pathname = pathname;
  requestTracking.method = req.method;
  requestTracking.request_started_at_ms = Date.now();
  requestTracking.localConfigModel = null;
  requestTracking.request_kind = detectRequestKind(req.headers, null);
  Object.assign(requestTracking, extractCodexTurnIdentifiers(req.headers, null));
  requestTracking.intercept_exempt_reason = null;
  req.__codexRetryGatewayRequestTracking = requestTracking;
  let upstreamUrl = buildUpstreamUrl(getInitialUpstreamBaseUrl(config), incomingUrl);
  requestTracking.request_link_entry = recordRequestLink(runtime.monitor, {
    method: req.method,
    url: upstreamUrl,
    gatewayRequestId: requestTracking.gateway_request_id,
    sessionId: requestTracking.session_id,
    turnId: requestTracking.turn_id,
    pathname,
    startedAtMs: requestTracking.request_started_at_ms,
  });
  attachRequestLinkResponseCapture(requestTracking.request_link_entry, res);

  const executionLease = await acquireProxyExecutionSlot(runtime, requestTracking, req, res);
  if (!executionLease) {
    return;
  }
  let providerPoolAffinityBindingLease = null;
  try {
    // 排队期间只保存轻量 ticket；获准后才读取当前配置和完整请求体。
    config = runtime.config;
    if (config.provider_pool?.enabled && !isProviderPoolSupportedPath(pathname)) {
      throw createProviderPoolDispatchError(
        `provider pool does not support endpoint ${pathname}`,
        "provider_pool_endpoint_unsupported",
        404,
      );
    }
    upstreamUrl = buildUpstreamUrl(getInitialUpstreamBaseUrl(config), incomingUrl);
    const updatedRequestLinkUrl = sanitizeRequestLinkUrl(upstreamUrl);
    if (requestTracking.request_link_entry && updatedRequestLinkUrl) {
      requestTracking.request_link_entry.url = updatedRequestLinkUrl;
      requestTracking.request_link_entry.updated_at = new Date().toISOString();
    }

    let requestBody;
    try {
    requestBody = await readRequestBody(req, config.request_body_limit_bytes);
    } catch (error) {
    const requestBodyLimitExceeded = error?.code === "request_body_limit_exceeded";
    const clientDisconnected =
      !requestBodyLimitExceeded &&
      (
        requestTracking.client_disconnect_signal?.aborted ||
        req.aborted ||
        error?.code === "ECONNRESET"
      );
    const bodyBytesRead = Number.isInteger(error?.requestBodyBytesRead)
      ? Math.max(0, error.requestBodyBytesRead)
      : null;
    updateRequestLinkRequestMetadata(requestTracking.request_link_entry, requestTracking, {
      bodyBytes: bodyBytesRead,
    });
    const rejectedSample = buildReasoningBehaviorAttemptSample(runtime, requestTracking, 0, false);
    rejectedSample.request_summary = {
      body_bytes: bodyBytesRead,
      body_sha256: null,
      sanitized_headers: sanitizeRequestHeaders(req.headers),
    };
    finalizeReasoningBehaviorSample(rejectedSample, createStructureAccumulator(), {
      final_action: clientDisconnected
        ? "client_disconnected"
        : requestBodyLimitExceeded
          ? "request_rejected"
          : "gateway_error",
      client_http_status: clientDisconnected
        ? null
        : Number.isInteger(error?.statusCode)
          ? error.statusCode
          : 502,
      failure_summary: buildFailureSummary(error),
      latest_log_seq: runtime.monitor.next_log_seq - 1,
    });
    recordReasoningBehaviorSample(runtime, rejectedSample);
    runtime.monitor.total_proxy_request_count += 1;
    if (clientDisconnected) {
      runtime.monitor.failed_proxy_request_count += 1;
      setRequestTrackingOutcome(requestTracking, "client_disconnected");
      return;
    }
      throw error;
    }
    let requestJson = isJsonContentType(req.headers["content-type"])
    ? parseJsonSafely(requestBody)
    : null;
  const originalPreviousResponseId =
    typeof requestJson?.previous_response_id === "string" &&
    requestJson.previous_response_id.length > 0
      ? requestJson.previous_response_id
      : null;
  requestTracking.requestJson = requestJson;
  requestTracking.request_kind = detectRequestKind(req.headers, requestJson);
  Object.assign(requestTracking, extractCodexTurnIdentifiers(req.headers, requestJson));
  requestTracking.intercept_exempt_reason = null;
  requestTracking.request_summary = buildRequestSummary(requestBody, req.headers);
  requestTracking.request_payload_excerpt = buildRequestPayloadExcerpt(requestBody);
  captureRequestLinkRequestContent(
    requestTracking.request_link_entry,
    requestBody,
    req.headers["content-type"],
  );
  runtime.lastClientUserAgent =
    typeof req.headers["user-agent"] === "string" ? req.headers["user-agent"].trim() : "";
  buildActiveProbeRequestProfile(runtime, requestJson);
  const localConfigModel = await getLocalConfigModel(runtime);
  requestTracking.localConfigModel = localConfigModel;
  const requestIsStream = Boolean(requestJson?.stream);
  const shouldInspect = matchPath(config, pathname);
  updateRequestLinkRequestMetadata(requestTracking.request_link_entry, requestTracking, {
    bodyBytes: requestBody.length,
    inspectionEnabled: shouldInspect,
  });
  const preparedContinuationRequest = maybePrepareContinuationRecoveryRequestBody(
    config,
    pathname,
    requestJson,
    requestBody,
    { shouldInspect, requestKind: requestTracking.request_kind },
  );
  requestJson = preparedContinuationRequest.requestJson;
  requestBody = preparedContinuationRequest.requestBody;
  requestTracking.requestJson = requestJson;
  requestTracking.continuation_recovery_base_request_json =
    isResponsesPath(pathname) && requestJson && typeof requestJson === "object" && requestJson.stream
      ? cloneJsonValue(requestJson)
      : null;
  requestTracking.strip_encrypted_reasoning_response =
    preparedContinuationRequest.autoAddedEncryptedReasoning === true ||
    shouldStripEncryptedContentFromContinuationResponse(config, pathname, shouldInspect, requestJson);
  const requestedModel = requestJson?.model ?? null;
  requestTracking.requested_model = requestedModel;
  let immutableAttemptRequestJson = cloneJsonValue(requestJson);
  let immutableAttemptRequestBody = Buffer.from(requestBody);
  const providerPoolRequestTask = {
    requestId: requestTracking.gateway_request_id,
    endpointKind: isResponsesPath(pathname) ? "responses" : "chat_completions",
    requestedModel,
    affinity: null,
  };
  let providerPoolAffinityContext = null;
  if (isProviderPoolAffinityEnabled(config, pathname)) {
    const affinityRuntime = getCurrentProviderPoolRuntime(runtime);
    if (originalPreviousResponseId) {
      const acquiredBinding = runtime.providerPoolAffinityStore.acquire(
        originalPreviousResponseId,
      );
      const constraint = acquiredBinding
        ? resolveCurrentProviderPoolAffinityConstraint(
            affinityRuntime,
            acquiredBinding.binding,
          )
        : null;
      if (acquiredBinding && constraint) {
        providerPoolAffinityBindingLease = acquiredBinding;
        providerPoolAffinityContext = {
          mode: "hit",
          previousResponseId: originalPreviousResponseId,
          binding: acquiredBinding.binding,
          staleBinding: null,
          constraint,
          candidates: null,
          candidateIndex: -1,
        };
      } else {
        providerPoolAffinityBindingLease = acquiredBinding;
        providerPoolAffinityContext = createProviderPoolAffinityDiscoveryContext(
          affinityRuntime,
          providerPoolRequestTask,
          {
            previousResponseId: originalPreviousResponseId,
            binding: acquiredBinding?.binding || null,
            staleBinding: acquiredBinding?.binding || null,
          },
        );
      }
    } else {
      providerPoolAffinityContext = {
        mode: "new",
        previousResponseId: null,
        binding: null,
        staleBinding: null,
        constraint: null,
        candidates: null,
        candidateIndex: -1,
      };
    }
  }
  const excludedProviderPoolCandidateIds = new Set();
  let providerSwitchesThisRound = 0;
  let providerSwitchesTotal = 0;
  const resetProviderSwitchRound = () => {
    excludedProviderPoolCandidateIds.clear();
    providerSwitchesThisRound = 0;
  };
  const canSwitchProviderPoolCandidate = (poolRuntime, lease) => {
    if (
      !poolRuntime ||
      !lease ||
      res.headersSent ||
      providerPoolAffinityContext?.mode === "hit" ||
      providerPoolAffinityContext?.mode === "discover"
    ) {
      return false;
    }
    const selection = poolRuntime.config?.selection || {};
    if (
      providerSwitchesThisRound >= Number(selection.max_provider_switches_per_round || 0) ||
      providerSwitchesTotal >= Number(selection.max_provider_switches_per_request || 0)
    ) {
      return false;
    }
    const excludedCandidateIds = new Set(excludedProviderPoolCandidateIds);
    excludedCandidateIds.add(lease.candidateId);
    return hasStaticProviderPoolCandidate(poolRuntime, providerPoolRequestTask, {
      excludedCandidateIds,
    });
  };
  const recordProviderPoolSwitch = (lease) => {
    excludedProviderPoolCandidateIds.add(lease.candidateId);
    providerSwitchesThisRound += 1;
    providerSwitchesTotal += 1;
  };
  requestTracking.total_deadline_at_ms = null;
  let guardRetryAttemptsUsed = 0;
  let totalRetryAttemptsUsed = 0;
  let pendingRetryDispatch = null;

  const completePendingRetryDispatch = (pendingRetry) => {
    if (pendingRetry.kind === "transport_policy") {
      if (config.log_match) {
        logger(
          `[upstream-unavailable] transport path=${pathname} status=fetch_failed action=internal_retry remaining=${pendingRetry.retryRemaining}`,
        );
      }
      recordUpstreamPolicyOutcome(
        runtime.monitor,
        pendingRetry.upstreamPolicy.trigger,
        "retry",
      );
    } else if (pendingRetry.kind === "policy") {
      if (config.log_match) {
        const logPrefix = getUpstreamPolicyLogPrefix(pendingRetry.upstreamPolicy.trigger);
        const streamKind = pendingRetry.streamKind || "non-stream";
        logger(
          `[${logPrefix}] ${streamKind} path=${pathname} status=${pendingRetry.reasoningSample.upstream_http_status} action=internal_retry remaining=${pendingRetry.retryRemaining}`,
        );
      }
      recordUpstreamPolicyOutcome(
        runtime.monitor,
        pendingRetry.upstreamPolicy.trigger,
        "retry",
      );
      recordBlockedResponse(
        runtime.monitor,
        pendingRetry.streamKind || "non-stream",
        "error_retry",
      );
      finalizeModelInsights(
        runtime.monitor,
        pathname,
        pendingRetry.modelContext,
        pendingRetry.errorPayload,
      );
    } else if (pendingRetry.kind === "first_progress_timeout") {
      recordTimeoutOutcome(runtime.monitor, "first_progress", "retry");
    } else if (pendingRetry.kind === "continuation_recovery") {
      recordContinuationRecoveryAttempt(runtime.monitor, requestTracking);
    }
    completeReasoningBehaviorSample({
      runtime,
      sample: pendingRetry.reasoningSample,
      structure: pendingRetry.structureAccumulator,
      modelContext: pendingRetry.modelContext,
      finalAction: pendingRetry.finalAction,
      clientHttpStatus: null,
      matchedCurrentRule: pendingRetry.matchedCurrentRule,
      blockedByGateway: true,
      failureSummary: pendingRetry.failureSummary,
      upstreamErrorContent: pendingRetry.upstream_error_content,
      requestFinishedAtMs: pendingRetry.requestFinishedAtMs,
      latestLogSeq: pendingRetry.latestLogSeq,
    });
  };

  const handlePendingRetryTotalTimeout = (pendingRetry) => {
    handleAttemptLatencyTimeout({
      runtime,
      config,
      monitor: runtime.monitor,
      pathname,
      requestTracking,
      modelContext: pendingRetry.modelContext,
      reasoningSample: pendingRetry.reasoningSample,
      structureAccumulator: pendingRetry.structureAccumulator,
      res,
      latencyGuard: pendingRetry.latencyGuard,
      upstreamStatus: pendingRetry.reasoningSample.upstream_http_status,
      errorPayload: pendingRetry.errorPayload,
      blockedResponseAlreadyRecorded: pendingRetry.blockedResponseAlreadyRecorded,
      modelInsightsAlreadyFinalized: pendingRetry.modelInsightsAlreadyFinalized,
      transportFailure:
        pendingRetry.kind === "transport_policy" || pendingRetry.transportFailure === true,
    });
  };

  const handlePendingRetryClientDisconnect = (pendingRetry) => {
    const transportFailure =
      pendingRetry.kind === "transport_policy" || pendingRetry.transportFailure === true;
    setRequestTrackingOutcome(
      requestTracking,
      transportFailure ? "client_disconnected" : "inspected",
    );
    pendingRetry.reasoningSample.retry_trigger = null;
    if (!pendingRetry.modelInsightsAlreadyFinalized) {
      finalizeModelInsights(
        runtime.monitor,
        pathname,
        pendingRetry.modelContext,
        pendingRetry.errorPayload,
      );
    }
    applyModelContextToReasoningSample(pendingRetry.reasoningSample, pendingRetry.modelContext);
    finalizeReasoningBehaviorSample(pendingRetry.reasoningSample, pendingRetry.structureAccumulator, {
      final_action: "client_disconnected",
      client_http_status: null,
      failure_summary: buildFailureSummary(new Error("client disconnected during retry wait")),
      latest_log_seq: runtime.monitor.next_log_seq - 1,
    });
    recordReasoningBehaviorSample(runtime, pendingRetry.reasoningSample);
  };

  const handleInitialClientDisconnectBeforeDispatch = (attemptState = {}) => {
    const modelContext =
      attemptState.modelContext ||
      createRequestModelContext(localConfigModel, requestJson?.model ?? null);
    const reasoningSample =
      attemptState.reasoningSample ||
      buildReasoningBehaviorAttemptSample(runtime, requestTracking, 0, requestIsStream);
    const structureAccumulator =
      attemptState.structureAccumulator || createStructureAccumulator();
    setRequestTrackingOutcome(requestTracking, "client_disconnected");
    applyModelContextToReasoningSample(reasoningSample, modelContext);
    finalizeReasoningBehaviorSample(reasoningSample, structureAccumulator, {
      final_action: "client_disconnected",
      client_http_status: null,
      failure_summary: buildFailureSummary(new Error("client disconnected before upstream dispatch")),
      latest_log_seq: runtime.monitor.next_log_seq - 1,
    });
    recordReasoningBehaviorSample(runtime, reasoningSample);
  };

    while (true) {
    const retryDispatch = pendingRetryDispatch;
    if (requestTracking.client_disconnect_signal?.aborted) {
      pendingRetryDispatch = null;
      if (retryDispatch) {
        handlePendingRetryClientDisconnect(retryDispatch);
      } else {
        handleInitialClientDisconnectBeforeDispatch();
      }
      return;
    }
    const attemptIndex = totalRetryAttemptsUsed + (retryDispatch ? 1 : 0);
    let activeProxyRequestStarted = false;
    const abortController = new AbortController();
    const abortAttemptForClientDisconnect = () => abortController.abort();
    requestTracking.client_disconnect_signal?.addEventListener(
      "abort",
      abortAttemptForClientDisconnect,
      { once: true },
    );
    if (requestTracking.client_disconnect_signal?.aborted) {
      abortController.abort();
    }
    const modelContext = createRequestModelContext(localConfigModel, requestJson?.model ?? null);
    const reasoningSample = buildReasoningBehaviorAttemptSample(
      runtime,
      requestTracking,
      attemptIndex,
      requestIsStream,
    );
    const structureAccumulator = createStructureAccumulator();
    let latencyGuard = null;
    let providerPoolRuntimeForLease = null;
    let providerPoolLease = null;
    let providerPoolHealthRecorder = null;
    markRequestLinkPhase(requestTracking.request_link_entry, "preparing");
    const releaseProviderPoolLeaseForAttempt = () => {
      if (!providerPoolLease) return false;
      const released = releaseCompositeLease(providerPoolRuntimeForLease, providerPoolLease);
      reasoningSample.lease_released_at_ms = Number.isFinite(providerPoolLease.releasedAtMs)
        ? providerPoolLease.releasedAtMs
        : null;
      reasoningSample.delivery_committed = Boolean(
        reasoningSample.response_forwarding_started ||
        Number.isFinite(reasoningSample.client_headers_sent_at_ms) ||
        res.headersSent,
      );
      syncRequestLinkAttemptProviderPoolTelemetry(requestTracking, reasoningSample);
      return released;
    };
    const advanceProviderPoolAffinityDiscovery = (errorPayload) => {
      if (providerPoolAffinityContext?.mode !== "discover") return false;
      const rejectedCandidate =
        providerPoolAffinityContext.constraint ||
        providerPoolAffinityContext.candidates[providerPoolAffinityContext.candidateIndex] ||
        null;
      const rejectedStateScopeKey = buildProviderPoolAffinityScopeKey(rejectedCandidate);
      if (rejectedStateScopeKey) {
        providerPoolAffinityContext.rejectedStateScopeKeys.add(rejectedStateScopeKey);
      }
      const nextCandidateIndex = providerPoolAffinityContext.candidateIndex + 1;
      providerPoolAffinityContext.candidateIndex = nextCandidateIndex;
      providerPoolAffinityContext.constraint = null;
      const latestProviderPoolRuntime = getCurrentProviderPoolRuntime(runtime);
      if (
        nextCandidateIndex >= providerPoolAffinityContext.candidates.length &&
        latestProviderPoolRuntime === providerPoolAffinityContext.candidateRuntime
      ) {
        throw createProviderPoolDispatchError(
          "all provider affinity discovery candidates rejected previous_response_id",
          "response_affinity_unresolved",
          409,
        );
      }
      totalRetryAttemptsUsed = attemptIndex + 1;
      completeReasoningBehaviorSample({
        runtime,
        sample: reasoningSample,
        structure: structureAccumulator,
        modelContext,
        finalAction: "response_affinity_discovery_next",
        failureSummary: buildFailureSummary(null, errorPayload),
      });
      return true;
    };
    const isCurrentProviderPoolAffinityStateNotFound = (payload) =>
      providerPoolAffinityContext?.mode === "discover" &&
      providerPoolLease &&
      isProviderPoolAffinityStateNotFound(providerPoolLease.providerConfig, payload);
    const commitCurrentProviderPoolAffinitySuccess = (responseId) =>
      commitProviderPoolAffinitySuccess(
        runtime,
        providerPoolAffinityContext,
        providerPoolLease,
        responseId,
      );

    try {
      const upstreamHeaders = cloneHeadersForUpstream(req.headers);
      let attemptUpstreamUrl = upstreamUrl;
      let attemptRequestBody = requestBody;
      const dispatchCheckAtMs = Date.now();
      if (
        pendingRetryDispatch?.latencyGuard.expireTotalDeadlineIfNeeded({
          overrideExisting: true,
          nowMs: dispatchCheckAtMs,
        })
      ) {
        const timedOutRetry = pendingRetryDispatch;
        pendingRetryDispatch = null;
        handlePendingRetryTotalTimeout(timedOutRetry);
        return;
      }
      if (requestTracking.client_disconnect_signal?.aborted) {
        pendingRetryDispatch = null;
        if (retryDispatch) {
          handlePendingRetryClientDisconnect(retryDispatch);
        } else {
          handleInitialClientDisconnectBeforeDispatch({
            modelContext,
            reasoningSample,
            structureAccumulator,
          });
        }
        return;
      }
      while (true) {
        const currentProviderPoolRuntime = getCurrentProviderPoolRuntime(runtime);
        if (!currentProviderPoolRuntime) {
          markRequestLinkPhase(requestTracking.request_link_entry, "preparing");
          attemptUpstreamUrl = buildUpstreamUrl(runtime.config.upstream_base_url, incomingUrl);
          break;
        }
        if (providerPoolAffinityContext?.mode === "hit") {
          const currentConstraint = resolveCurrentProviderPoolAffinityConstraint(
            currentProviderPoolRuntime,
            providerPoolAffinityContext.binding,
          );
          if (currentConstraint) {
            providerPoolAffinityContext.constraint = currentConstraint;
          } else {
            const staleBinding = providerPoolAffinityContext.binding;
            providerPoolAffinityContext = createProviderPoolAffinityDiscoveryContext(
              currentProviderPoolRuntime,
              providerPoolRequestTask,
              {
                previousResponseId: originalPreviousResponseId,
                binding: staleBinding,
                staleBinding,
              },
            );
          }
        }
        if (providerPoolAffinityContext?.mode === "discover") {
          if (providerPoolAffinityContext.candidateRuntime !== currentProviderPoolRuntime) {
            refreshProviderPoolAffinityDiscoveryContext(
              providerPoolAffinityContext,
              currentProviderPoolRuntime,
              providerPoolRequestTask,
            );
          }
          if (providerPoolAffinityContext.sourceCandidateCount === 0) {
            throw createProviderPoolDispatchError(
              "provider pool has no statically eligible affinity discovery candidate",
              "provider_pool_no_eligible_candidate",
            );
          }
          if (providerPoolAffinityContext.candidates.length === 0) {
            throw createProviderPoolDispatchError(
              "all provider affinity discovery candidates rejected previous_response_id",
              "response_affinity_unresolved",
              409,
            );
          }
          providerPoolAffinityContext.constraint =
            providerPoolAffinityContext.candidates[
              providerPoolAffinityContext.candidateIndex
            ] || null;
          if (!providerPoolAffinityContext.constraint) {
            throw createProviderPoolDispatchError(
              "all provider affinity discovery candidates rejected previous_response_id",
              "response_affinity_unresolved",
              409,
            );
          }
        }
        providerPoolRequestTask.affinity =
          providerPoolAffinityContext?.mode === "hit" ||
          providerPoolAffinityContext?.mode === "discover"
            ? providerPoolAffinityContext.constraint
            : null;
        providerPoolRequestTask.affinityOrigin = providerPoolAffinityContext?.mode === "hit"
          ? "binding_hit"
          : providerPoolAffinityContext?.mode === "discover"
            ? "discovery_constraint"
            : null;
        markRequestLinkPhase(requestTracking.request_link_entry, "dispatch_waiting");
        const compositeLeaseOptions = {
          excludedCandidateIds: excludedProviderPoolCandidateIds,
          signal: abortController.signal,
        };
        if (providerPoolAffinityContext?.mode === "discover") {
          compositeLeaseOptions.refreshRequestTask = (requestTask, waiterRuntime) => {
            refreshProviderPoolAffinityDiscoveryContext(
              providerPoolAffinityContext,
              waiterRuntime,
              requestTask,
            );
            providerPoolAffinityContext.constraint =
              providerPoolAffinityContext.candidates[0] || null;
            requestTask.affinity = providerPoolAffinityContext.constraint;
            requestTask.affinityOrigin = "discovery_constraint";
            return requestTask;
          };
        }
        const leaseResult = await acquireCompositeLease(
          currentProviderPoolRuntime,
          providerPoolRequestTask,
          compositeLeaseOptions,
        );
        if (leaseResult.lease) {
          if (
            requestTracking.client_disconnect_signal?.aborted ||
            runtime.shutting_down ||
            currentProviderPoolRuntime.config !== runtime.config.provider_pool
          ) {
            releaseCompositeLease(currentProviderPoolRuntime, leaseResult.lease);
            if (requestTracking.client_disconnect_signal?.aborted) {
              pendingRetryDispatch = null;
              if (retryDispatch) {
                handlePendingRetryClientDisconnect(retryDispatch);
              } else {
                handleInitialClientDisconnectBeforeDispatch({
                  modelContext,
                  reasoningSample,
                  structureAccumulator,
                });
              }
              return;
            }
            if (runtime.shutting_down) throw createGatewayShuttingDownError();
            continue;
          }
          providerPoolRuntimeForLease = currentProviderPoolRuntime;
          providerPoolLease = leaseResult.lease;
          markRequestLinkPhase(requestTracking.request_link_entry, "preparing");
          const selectionReason = providerPoolAffinityContext?.mode === "hit"
            ? "affinity_hit"
            : providerPoolAffinityContext?.mode === "discover"
              ? "affinity_discovery"
              : providerSwitchesTotal > 0
                ? "provider_switch"
                : retryDispatch
                  ? "retry_dispatch"
                  : providerPoolLease.selectionMode;
          applyProviderPoolLeaseToReasoningSample(reasoningSample, providerPoolLease, {
            requestedModel,
            selectionReason,
            switchIndex: providerSwitchesTotal,
          });
          providerPoolHealthRecorder = createProviderPoolAttemptHealthRecorder(
            runtime,
            providerPoolLease,
            requestTracking,
            reasoningSample,
          );
          attemptUpstreamUrl = buildUpstreamUrl(
            providerPoolLease.providerConfig.base_url,
            incomingUrl,
          );
          attemptRequestBody = buildProviderPoolAttemptBody(
            immutableAttemptRequestBody,
            immutableAttemptRequestJson,
            providerPoolLease.routedModel,
          );
          applyProviderPoolCredential(upstreamHeaders, providerPoolLease.accountConfig);
          modelContext.routedModel = providerPoolLease.routedModel;
          break;
        }
        if (
          leaseResult.reason === "client_aborted" ||
          requestTracking.client_disconnect_signal?.aborted
        ) {
          pendingRetryDispatch = null;
          if (retryDispatch) {
            handlePendingRetryClientDisconnect(retryDispatch);
          } else {
            handleInitialClientDisconnectBeforeDispatch({
              modelContext,
              reasoningSample,
              structureAccumulator,
            });
          }
          return;
        }
        if (leaseResult.reason === "gateway_shutting_down" || runtime.shutting_down) {
          throw createGatewayShuttingDownError();
        }
        if (
          leaseResult.reason === "runtime_replaced" ||
          leaseResult.reason === "runtime_retired" ||
          leaseResult.reason === "provider_pool_disabled"
        ) {
          if (
            leaseResult.reason === "runtime_retired" &&
            runtime.providerPoolRuntime === currentProviderPoolRuntime
          ) {
            runtime.providerPoolRuntime = null;
          }
          continue;
        }
        if (leaseResult.reason === "no_static_candidate") {
          throw createProviderPoolDispatchError(
            "provider pool has no statically eligible candidate for this endpoint/model",
            "provider_pool_no_eligible_candidate",
          );
        }
        throw createProviderPoolDispatchError(
          `provider pool dispatch failed (${leaseResult.reason || "unknown"})`,
          "provider_pool_no_dispatchable_candidate",
        );
      }
      const sanitizedAttemptUrl = sanitizeRequestLinkUrl(attemptUpstreamUrl);
      if (requestTracking.request_link_entry && sanitizedAttemptUrl) {
        requestTracking.request_link_entry.url = sanitizedAttemptUrl;
        requestTracking.request_link_entry.updated_at = new Date().toISOString();
      }
      const upstreamFetchStartedAtMs = Date.now();
      if (
        pendingRetryDispatch?.latencyGuard.expireTotalDeadlineIfNeeded({
          overrideExisting: true,
          nowMs: upstreamFetchStartedAtMs,
        })
      ) {
        const timedOutRetry = pendingRetryDispatch;
        pendingRetryDispatch = null;
        handlePendingRetryTotalTimeout(timedOutRetry);
        return;
      }
      if (
        !Number.isFinite(requestTracking.total_deadline_at_ms) &&
        shouldInspect &&
        config.latency_guard?.enabled &&
        config.latency_guard.total_timeout_ms > 0
      ) {
        requestTracking.total_deadline_at_ms =
          upstreamFetchStartedAtMs + config.latency_guard.total_timeout_ms;
      }
      const upstreamResponseOutcomePromise = fetch(attemptUpstreamUrl, {
        method: req.method,
        headers: upstreamHeaders,
        body: attemptRequestBody.length > 0 ? attemptRequestBody : undefined,
        signal: abortController.signal,
      }).then(
        (response) => ({
          response,
          error: null,
          headersAtMs: Date.now(),
        }),
        (error) => ({ response: null, error, headersAtMs: null }),
      );
      latencyGuard = createAttemptLatencyGuard(
        shouldInspect ? config : { latency_guard: DEFAULT_CONFIG.latency_guard },
        requestTracking,
        abortController,
        upstreamFetchStartedAtMs,
      );
      reasoningSample.upstream_fetch_started_at_ms = upstreamFetchStartedAtMs;
      reasoningSample.upstream_fetch_started_at = toIsoStringOrNull(
        upstreamFetchStartedAtMs,
      );
      markRequestLinkAttemptStarted(
        runtime.monitor,
        requestTracking,
        reasoningSample,
        upstreamFetchStartedAtMs,
      );
      totalRetryAttemptsUsed = attemptIndex;
      if (retryDispatch?.retry_budget === "dedicated") {
        const trigger = retryDispatch.upstreamPolicy?.trigger;
        if (trigger) {
          requestTracking.upstream_policy_retry_attempts[trigger] =
            Number(requestTracking.upstream_policy_retry_attempts[trigger] || 0) + 1;
        }
      } else if (retryDispatch) {
        guardRetryAttemptsUsed += 1;
      }
      requestTracking.guardRetryRemaining = Math.max(
        0,
        Number(config.guard_retry_attempts || 0) - guardRetryAttemptsUsed,
      );
      requestTracking.guardRetryAttemptsUsed = guardRetryAttemptsUsed;
      reasoningSample.internal_retry_remaining = requestTracking.guardRetryRemaining;
      reasoningSample.retry_budget_used = requestTracking.guardRetryAttemptsUsed;
      reasoningSample.retry_budget_remaining = requestTracking.guardRetryRemaining;
      runtime.monitor.total_proxy_request_count += 1;
      recordActiveProxyRequestStart(runtime.monitor, pathname);
      activeProxyRequestStarted = true;

      if (pendingRetryDispatch) {
        await waitForRetryDispatchTurn();
        const completedRetry = pendingRetryDispatch;
        pendingRetryDispatch = null;
        completePendingRetryDispatch(completedRetry);
      }
      const upstreamResponseOutcome = await upstreamResponseOutcomePromise;
      latencyGuard.expireTotalDeadlineIfNeeded({ overrideExisting: true });
      latencyGuard.expireFirstProgressDeadlineIfNeeded();
      if (latencyGuard.timeoutPhase) {
        throw upstreamResponseOutcome.error || new Error("upstream latency deadline expired after fetch");
      }
      if (upstreamResponseOutcome.error) {
        throw upstreamResponseOutcome.error;
      }
      let upstreamResponse = upstreamResponseOutcome.response;
      reasoningSample.upstream_headers_at_ms = upstreamResponseOutcome.headersAtMs;
      reasoningSample.upstream_headers_at = toIsoStringOrNull(
        reasoningSample.upstream_headers_at_ms,
      );
      reasoningSample.upstream_http_status = upstreamResponse.status;
      if (providerPoolLease) {
        upstreamResponse = await redactProviderPoolUpstreamResponse(
          upstreamResponse,
          providerPoolLease.accountConfig,
        );
      }

      if (
        providerPoolLease &&
        upstreamResponse.status >= 400 &&
        canSwitchProviderPoolCandidate(providerPoolRuntimeForLease, providerPoolLease)
      ) {
        const switchBody = Buffer.from(await upstreamResponse.arrayBuffer());
        const switchPayload = isJsonContentType(upstreamResponse.headers.get("content-type"))
          ? parseJsonSafely(switchBody)
          : null;
        const switchPolicy = classifyUpstreamErrorPolicy(
          config,
          upstreamResponse,
          switchPayload,
          switchBody,
        );
        providerPoolHealthRecorder?.recordResponse({
          status: upstreamResponse.status,
          payload: switchPayload,
          upstreamPolicy: switchPolicy,
          headers: upstreamResponse.headers,
        });
        if (
          !isProviderPoolSwitchableResponse(
            upstreamResponse.status,
            switchPayload,
            switchPolicy,
          ) ||
          !canSwitchProviderPoolCandidate(providerPoolRuntimeForLease, providerPoolLease)
        ) {
          upstreamResponse = new Response(switchBody, {
            status: upstreamResponse.status,
            statusText: upstreamResponse.statusText,
            headers: upstreamResponse.headers,
          });
        } else {
          const switchError = new Error(`upstream returned HTTP ${upstreamResponse.status}`);
          switchError.name = "UpstreamHttpError";
          switchError.code = `http_${upstreamResponse.status}`;
          switchError.errorType = "upstream_http_error";
          recordProviderPoolSwitch(providerPoolLease);
          totalRetryAttemptsUsed = attemptIndex + 1;
          completeReasoningBehaviorSample({
            runtime,
            sample: reasoningSample,
            structure: structureAccumulator,
            modelContext,
            finalAction: "provider_switch_internal_retry",
            failureSummary: buildFailureSummary(switchError),
          });
          continue;
        }
      }

      const upstreamContentType = upstreamResponse.headers.get("content-type");
      const responseIsStream =
        upstreamResponse.status < 400 &&
        (
          isSseContentType(upstreamContentType) ||
          (requestIsStream && !isJsonContentType(upstreamContentType))
        );

      if (!shouldInspect) {
        const bypassAffinityStreamRead =
          responseIsStream && providerPoolAffinityContext
            ? await readProviderPoolAffinityBypassStream(upstreamResponse, {
                discoveryEnabled: providerPoolAffinityContext.mode === "discover",
                isStateNotFoundPayload: isCurrentProviderPoolAffinityStateNotFound,
              })
            : null;
        const body = bypassAffinityStreamRead
          ? bypassAffinityStreamRead.body
          : Buffer.from(await upstreamResponse.arrayBuffer());
        let parsed = null;
        let affinityStateNotFoundPayload =
          bypassAffinityStreamRead?.stateNotFoundPayload || null;
        let affinitySseSignals = null;
        if (body.length > 0) {
          reasoningSample.final_chunk_at_ms = Date.now();
          reasoningSample.final_chunk_at = toIsoStringOrNull(reasoningSample.final_chunk_at_ms);
        }
        if (isJsonContentType(upstreamResponse.headers.get("content-type"))) {
          parsed = parseJsonSafely(body);
          if (parsed) {
            applyPayloadModelSignals(modelContext, parsed, { fromFinalResponse: true });
            applyParsedUsageToReasoningSample(reasoningSample, parsed);
            applyStructureSignalsFromPayload(parsed, structureAccumulator);
            if (payloadHasMeaningfulProgress(parsed)) {
              markReasoningSampleFirstProgress(reasoningSample);
              latencyGuard.markFirstProgress();
            }
          }
        }
        if (isCurrentProviderPoolAffinityStateNotFound(parsed)) {
          affinityStateNotFoundPayload = parsed;
        }
        if (responseIsStream && providerPoolAffinityContext) {
          const affinitySseState = createSseInspectionState(true);
          const affinityPayloads = parseSsePayloads(affinitySseState, body);
          affinityPayloads.push(...flushSsePayloads(affinitySseState, {
            endOfStream: true,
          }));
          const affinitySseTerminalState = createResponsesSseTerminalState();
          for (const payload of affinityPayloads) {
            applyPayloadModelSignals(modelContext, payload, {
              fromStream: true,
              fromFinalResponse: payload?.type === "response.completed",
            });
            applyParsedUsageToReasoningSample(reasoningSample, payload);
            applyStructureSignalsFromPayload(payload, structureAccumulator, {
              fromStream: true,
            });
            observeResponsesSseTerminalPayload(affinitySseTerminalState, payload);
            if (
              !affinityStateNotFoundPayload &&
              bypassAffinityStreamRead?.discoveryOpen !== false &&
              isCurrentProviderPoolAffinityStateNotFound(payload)
            ) {
              affinityStateNotFoundPayload = payload;
            }
          }
          affinitySseSignals = {
            terminalState: affinitySseTerminalState,
            inspectionState: affinitySseState,
          };
        }
        const affinitySuccess = responseIsStream
          ? isCleanSuccessfulResponsesSse({
              status: upstreamResponse.status,
              terminalState: affinitySseSignals?.terminalState,
              inspectionState: affinitySseSignals?.inspectionState,
              clientAborted: requestTracking.client_disconnect_signal?.aborted,
            })
          : isSuccessfulResponsesNonStreamPayload(parsed);
        if (!affinityStateNotFoundPayload) {
          providerPoolHealthRecorder?.recordResponse({
            status: upstreamResponse.status,
            payload: parsed,
            upstreamPolicy: classifyUpstreamErrorPolicy(
              config,
              upstreamResponse,
              parsed,
              body,
            ),
            headers: upstreamResponse.headers,
            successfulResponse:
              responseIsStream && isResponsesPath(pathname) ? affinitySuccess : null,
          });
        }
        if (affinityStateNotFoundPayload) {
          advanceProviderPoolAffinityDiscovery(affinityStateNotFoundPayload);
          continue;
        }
        finalizeModelInsights(
          runtime.monitor,
          pathname,
          modelContext,
          upstreamResponse.status >= 400 ? parsed : null,
        );
        if (
          affinitySuccess &&
          upstreamResponse.status >= 200 &&
          upstreamResponse.status < 300 &&
          !requestTracking.client_disconnect_signal?.aborted
        ) {
          commitCurrentProviderPoolAffinitySuccess(modelContext.responseId);
        }
        copyHeadersToClient(upstreamResponse.headers, res, {
          stripSetCookie: Boolean(providerPoolLease),
        });
        res.writeHead(upstreamResponse.status);
        markReasoningSampleClientHeadersSent(reasoningSample);
        if (body.length > 0) {
          markReasoningSampleClientWrite(reasoningSample);
        }
        res.end(body);
        recordBypassedProxyRequest(runtime.monitor, pathname);
        setRequestTrackingOutcome(requestTracking, "bypassed");
        applyModelContextToReasoningSample(reasoningSample, modelContext);
        finalizeReasoningBehaviorSample(reasoningSample, structureAccumulator, {
          final_action: "bypassed",
          client_http_status: upstreamResponse.status,
          latest_log_seq: runtime.monitor.next_log_seq - 1,
        });
        recordReasoningBehaviorSample(runtime, reasoningSample);
        return;
      }

      const handlerResult = responseIsStream
        ? await handleStreaming({
            runtime,
            config,
            logger,
            monitor: runtime.monitor,
            pathname,
            requestTracking,
            modelContext,
            reasoningSample,
            structureAccumulator,
            upstreamResponse,
            res,
            abortController,
            latencyGuard,
            onProviderPoolUpstreamOutcome: (outcome) =>
              providerPoolHealthRecorder?.recordResponse(outcome),
            onProviderPoolTransportFailure: () =>
              providerPoolHealthRecorder?.recordTransportFailure(),
            canProviderPoolSwitch: (outcome = null) =>
              Boolean(
                providerPoolLease &&
                canSwitchProviderPoolCandidate(
                  providerPoolRuntimeForLease,
                  providerPoolLease,
                ) &&
                (
                  !outcome ||
                  isProviderPoolSwitchableResponse(
                    outcome.status,
                    outcome.payload,
                    outcome.upstreamPolicy,
                  )
                )
              ),
            isProviderPoolAffinityStateNotFoundPayload:
              isCurrentProviderPoolAffinityStateNotFound,
            providerPoolAffinityDiscovery:
              providerPoolAffinityContext?.mode === "discover",
            preserveProviderPoolAffinityPreviousResponseId:
              Boolean(providerPoolAffinityContext?.previousResponseId),
            onProviderPoolAffinitySuccess:
              commitCurrentProviderPoolAffinitySuccess,
            stripProviderPoolSetCookie: Boolean(providerPoolLease),
          })
        : await handleNonStreaming({
            runtime,
            config,
            logger,
            monitor: runtime.monitor,
            pathname,
            requestTracking,
            modelContext,
            reasoningSample,
            structureAccumulator,
            upstreamResponse,
            res,
            latencyGuard,
            onProviderPoolUpstreamOutcome: (outcome) =>
              providerPoolHealthRecorder?.recordResponse(outcome),
            isProviderPoolAffinityStateNotFoundPayload:
              isCurrentProviderPoolAffinityStateNotFound,
            onProviderPoolAffinitySuccess:
              commitCurrentProviderPoolAffinitySuccess,
            stripProviderPoolSetCookie: Boolean(providerPoolLease),
          });

      if (handlerResult?.affinityDiscoveryNext) {
        advanceProviderPoolAffinityDiscovery(handlerResult.errorPayload);
        continue;
      }

      if (handlerResult?.providerSwitch) {
        const switchError = handlerResult.error || new Error("upstream stream requested provider switch");
        switchError.name ||= "UpstreamStreamError";
        switchError.code ||= "upstream_stream_failure";
        switchError.errorType ||= "upstream_stream_error";
        recordProviderPoolSwitch(providerPoolLease);
        totalRetryAttemptsUsed = attemptIndex + 1;
        completeReasoningBehaviorSample({
          runtime,
          sample: reasoningSample,
          structure: structureAccumulator,
          modelContext,
          finalAction: "provider_switch_internal_retry",
          failureSummary: buildFailureSummary(switchError, handlerResult.errorPayload),
        });
        continue;
      }

      if (handlerResult?.policyRetry) {
        const retryDecisionFinishedAtMs = Date.now();
        const retryDecisionLatestLogSeq = runtime.monitor.next_log_seq - 1;
        releaseProviderPoolLeaseForAttempt();
        markRequestLinkPhase(requestTracking.request_link_entry, "retry_waiting");
        const delayCompleted = await waitForRetryDelay(
          handlerResult.retryDelayMs,
          abortController.signal,
        );
        if (!delayCompleted) {
          if (requestTracking.client_disconnect_signal?.aborted) {
            handlePendingRetryClientDisconnect({
              reasoningSample,
              structureAccumulator,
              modelContext,
              errorPayload: handlerResult.errorPayload,
            });
            return;
          }
          if (latencyGuard.timeoutPhase) {
            handleAttemptLatencyTimeout({
              runtime,
              config,
              monitor: runtime.monitor,
              pathname,
              requestTracking,
              modelContext,
              reasoningSample,
              structureAccumulator,
              res,
              latencyGuard,
              upstreamStatus: reasoningSample.upstream_http_status,
              errorPayload: handlerResult.errorPayload,
            });
            return;
          }
          throw new Error("upstream policy retry wait aborted");
        }
        if (requestTracking.client_disconnect_signal?.aborted) {
          handlePendingRetryClientDisconnect({
            reasoningSample,
            structureAccumulator,
            modelContext,
            errorPayload: handlerResult.errorPayload,
          });
          return;
        }
        if (latencyGuard.expireTotalDeadlineIfNeeded()) {
          handleAttemptLatencyTimeout({
            runtime,
            config,
            monitor: runtime.monitor,
            pathname,
            requestTracking,
            modelContext,
            reasoningSample,
            structureAccumulator,
            res,
            latencyGuard,
            upstreamStatus: reasoningSample.upstream_http_status,
            errorPayload: handlerResult.errorPayload,
          });
          return;
        }
        pendingRetryDispatch = {
          kind: "policy",
          retry_budget: handlerResult.upstreamPolicy.retry_budget || "guard",
          finalAction: `${handlerResult.upstreamPolicy.trigger}_internal_retry`,
          matchedCurrentRule: false,
          failureSummary: buildFailureSummary(null, handlerResult.errorPayload),
          requestFinishedAtMs: retryDecisionFinishedAtMs,
          latestLogSeq: retryDecisionLatestLogSeq,
          blockedResponseAlreadyRecorded: false,
          modelInsightsAlreadyFinalized: false,
          upstreamPolicy: handlerResult.upstreamPolicy,
          errorPayload: handlerResult.errorPayload,
          upstream_error_content: handlerResult.upstream_error_content,
          retryRemaining: handlerResult.retryRemaining,
          streamKind: handlerResult.streamKind || "non-stream",
          latencyGuard,
          modelContext,
          reasoningSample,
          structureAccumulator,
        };
        resetProviderSwitchRound();
        continue;
      }

      if (
        handlerResult?.continuationRecovery &&
        guardRetryAttemptsUsed < Number(config.guard_retry_attempts || 0)
      ) {
        requestTracking.continuation_recovery_attempted = true;
        requestBody = handlerResult.requestBody;
        requestJson = handlerResult.requestJson;
        requestTracking.requestJson = requestJson;
        immutableAttemptRequestJson = cloneJsonValue(requestJson);
        immutableAttemptRequestBody = Buffer.from(requestBody);
        requestTracking.strip_encrypted_reasoning_response = true;
        pendingRetryDispatch = {
          kind: "continuation_recovery",
          finalAction: "continuation_recovery",
          matchedCurrentRule: true,
          failureSummary: null,
          requestFinishedAtMs: Date.now(),
          latestLogSeq: runtime.monitor.next_log_seq - 1,
          blockedResponseAlreadyRecorded: true,
          modelInsightsAlreadyFinalized: true,
          latencyGuard,
          modelContext,
          reasoningSample,
          structureAccumulator,
        };
        resetProviderSwitchRound();
        continue;
      }

      if (handlerResult?.guardRetry && guardRetryAttemptsUsed < Number(config.guard_retry_attempts || 0)) {
        pendingRetryDispatch = {
          kind: "reasoning_guard",
          finalAction: "internal_retry",
          matchedCurrentRule: true,
          failureSummary: null,
          requestFinishedAtMs: Date.now(),
          latestLogSeq: runtime.monitor.next_log_seq - 1,
          blockedResponseAlreadyRecorded: true,
          modelInsightsAlreadyFinalized: true,
          latencyGuard,
          modelContext,
          reasoningSample,
          structureAccumulator,
        };
        resetProviderSwitchRound();
        continue;
      }
      return;
    } catch (error) {
      const providerPoolStreamTermination = Boolean(
        providerPoolLease &&
        reasoningSample.upstream_headers_at_ms &&
        !latencyGuard?.timeoutPhase &&
        isExpectedStreamTermination(error),
      );
      const transportFailure =
        isRetryableUpstreamFetchError(error) || providerPoolStreamTermination;
      if (requestTracking.client_disconnect_signal?.aborted) {
        runtime.monitor.failed_proxy_request_count += 1;
        setRequestTrackingOutcome(requestTracking, "client_disconnected");
        applyModelContextToReasoningSample(reasoningSample, modelContext);
        finalizeReasoningBehaviorSample(reasoningSample, structureAccumulator, {
          final_action: "client_disconnected",
          client_http_status: null,
          failure_summary: buildFailureSummary(error),
          latest_log_seq: runtime.monitor.next_log_seq - 1,
        });
        recordReasoningBehaviorSample(runtime, reasoningSample);
        return;
      }
      latencyGuard?.expireTotalDeadlineIfNeeded({ overrideExisting: true });
      latencyGuard?.expireFirstProgressDeadlineIfNeeded();
      if (transportFailure && !latencyGuard?.timeoutPhase) {
        latencyGuard?.endFirstProgressWindow();
      }
      if (latencyGuard?.timeoutPhase) {
        const timeoutResult = handleAttemptLatencyTimeout({
          runtime,
          config,
          monitor: runtime.monitor,
          pathname,
          requestTracking,
          modelContext,
          reasoningSample,
          structureAccumulator,
          res,
          latencyGuard,
          upstreamStatus: reasoningSample.upstream_http_status,
          transportFailure,
        });
        if (
          timeoutResult?.timeoutRetry &&
          guardRetryAttemptsUsed < Number(config.guard_retry_attempts || 0)
        ) {
          pendingRetryDispatch = {
            kind: "first_progress_timeout",
            finalAction: "first_progress_timeout_internal_retry",
            matchedCurrentRule: Boolean(reasoningSample.matched_current_rule),
            failureSummary: timeoutResult.failureSummary,
            requestFinishedAtMs: Date.now(),
            latestLogSeq: runtime.monitor.next_log_seq - 1,
            blockedResponseAlreadyRecorded: true,
            modelInsightsAlreadyFinalized: true,
            latencyGuard,
            modelContext,
            reasoningSample,
            structureAccumulator,
            transportFailure,
          };
          resetProviderSwitchRound();
          continue;
        }
        return;
      }
      if (transportFailure) {
        providerPoolHealthRecorder?.recordTransportFailure();
      }
      if (
        transportFailure &&
        providerPoolLease &&
        canSwitchProviderPoolCandidate(providerPoolRuntimeForLease, providerPoolLease)
      ) {
        recordProviderPoolSwitch(providerPoolLease);
        totalRetryAttemptsUsed = attemptIndex + 1;
        completeReasoningBehaviorSample({
          runtime,
          sample: reasoningSample,
          structure: structureAccumulator,
          modelContext,
          finalAction: "provider_switch_internal_retry",
          failureSummary: buildFailureSummary(error),
        });
        continue;
      }
      if (transportFailure && shouldInspect) {
        const upstreamPolicy = buildTransportUpstreamUnavailablePolicy(config);
        const retryState = getUpstreamPolicyRetryState(upstreamPolicy, requestTracking);
        const retryDelay = resolveUpstreamPolicyRetryDelay(
          upstreamPolicy,
          null,
          retryState.used,
        );
        const totalDeadlineRemainingMs = Number.isFinite(requestTracking.total_deadline_at_ms)
          ? requestTracking.total_deadline_at_ms - Date.now()
          : Number.POSITIVE_INFINITY;
        const canPolicyRetry =
          actionRequestsRetry(upstreamPolicy.action) &&
          retryDelay.delayAllowed &&
          retryDelay.retryDelayMs <= totalDeadlineRemainingMs &&
          retryState.remaining > 0;
        const failureSummary = buildFailureSummary(error);
        const retryDecisionFinishedAtMs = Date.now();
        const retryDecisionLatestLogSeq = runtime.monitor.next_log_seq - 1;
        const transportPendingRetry = {
          kind: "transport_policy",
          retry_budget: "dedicated",
          finalAction: "upstream_unavailable_internal_retry",
          matchedCurrentRule: false,
          failureSummary,
          requestFinishedAtMs: retryDecisionFinishedAtMs,
          latestLogSeq: retryDecisionLatestLogSeq,
          blockedResponseAlreadyRecorded: false,
          modelInsightsAlreadyFinalized: false,
          upstreamPolicy,
          errorPayload: null,
          retryRemaining: retryState.remaining,
          streamKind: requestIsStream ? "stream" : "non-stream",
          latencyGuard,
          modelContext,
          reasoningSample,
          structureAccumulator,
        };

        recordUpstreamPolicyTrigger(runtime.monitor, upstreamPolicy.trigger);
        reasoningSample.policy_trigger = upstreamPolicy.trigger;
        reasoningSample.policy_action = upstreamPolicy.action;
        reasoningSample.retry_budget_used = retryState.used;
        reasoningSample.retry_trigger = canPolicyRetry ? upstreamPolicy.trigger : null;
        reasoningSample.retry_delay_ms = canPolicyRetry ? retryDelay.retryDelayMs : null;
        reasoningSample.retry_after_raw = retryDelay.retryAfterRaw;
        reasoningSample.retry_after_ms = retryDelay.retryAfterMs;
        reasoningSample.retry_budget_remaining = retryState.remaining;

        if (canPolicyRetry) {
          releaseProviderPoolLeaseForAttempt();
          markRequestLinkPhase(requestTracking.request_link_entry, "retry_waiting");
          const delayCompleted = await waitForRetryDelay(
            retryDelay.retryDelayMs,
            abortController.signal,
          );
          if (!delayCompleted || requestTracking.client_disconnect_signal?.aborted) {
            if (requestTracking.client_disconnect_signal?.aborted) {
              recordFailedProxyRequestForSample(
                runtime.monitor,
                requestTracking,
                reasoningSample,
              );
              handlePendingRetryClientDisconnect(transportPendingRetry);
              return;
            }
            if (latencyGuard?.timeoutPhase) {
              handleAttemptLatencyTimeout({
                runtime,
                config,
                monitor: runtime.monitor,
                pathname,
                requestTracking,
                modelContext,
                reasoningSample,
                structureAccumulator,
                res,
                latencyGuard,
                upstreamStatus: null,
                transportFailure: true,
              });
              return;
            }
          }
          if (latencyGuard?.expireTotalDeadlineIfNeeded()) {
            handleAttemptLatencyTimeout({
              runtime,
              config,
              monitor: runtime.monitor,
              pathname,
              requestTracking,
              modelContext,
              reasoningSample,
              structureAccumulator,
              res,
              latencyGuard,
              upstreamStatus: null,
              transportFailure: true,
            });
            return;
          }
          recordFailedProxyRequestForSample(
            runtime.monitor,
            requestTracking,
            reasoningSample,
          );
          pendingRetryDispatch = transportPendingRetry;
          resetProviderSwitchRound();
          continue;
        }

        recordUpstreamPolicyOutcome(runtime.monitor, upstreamPolicy.trigger, "return_502");
        if (config.log_match) {
          logger(
            `[upstream-unavailable] transport path=${pathname} status=fetch_failed action=return_status_502`,
          );
        }
      }
      const failureAction = transportFailure
        ? "upstream_fetch_failed"
        : error?.code === "request_body_limit_exceeded"
          ? "request_rejected"
          : "gateway_error";
      recordFailedProxyRequestForSample(runtime.monitor, requestTracking, reasoningSample);
      applyModelContextToReasoningSample(reasoningSample, modelContext);
      finalizeReasoningBehaviorSample(reasoningSample, structureAccumulator, {
        final_action: failureAction,
        client_http_status: transportFailure
          ? 502
          : Number.isInteger(error?.statusCode)
            ? error.statusCode
            : null,
        failure_summary: buildFailureSummary(error),
        latest_log_seq: runtime.monitor.next_log_seq - 1,
      });
      recordReasoningBehaviorSample(runtime, reasoningSample);
      throw error;
    } finally {
      releaseProviderPoolLeaseForAttempt();
      latencyGuard?.clear();
      requestTracking.client_disconnect_signal?.removeEventListener(
        "abort",
        abortAttemptForClientDisconnect,
      );
      if (activeProxyRequestStarted) {
        recordActiveProxyRequestEnd(runtime.monitor, pathname);
      }
    }
    }
  } finally {
    if (providerPoolAffinityBindingLease) {
      try {
        providerPoolAffinityBindingLease.release();
      } catch {
        try {
          runtime.logger("[provider-pool-affinity] phase=request_release code=release_failed");
        } catch {
          // affinity lease 清理失败不能覆盖请求终态。
        }
      }
      providerPoolAffinityBindingLease = null;
    }
    if (runtime.providerPoolHealthRuntime && requestTracking.gateway_request_id) {
      try {
        releaseProviderPoolHealthRequest(
          runtime.providerPoolHealthRuntime,
          requestTracking.gateway_request_id,
        );
      } catch {
        try {
          runtime.logger("[provider-pool-health] phase=request_release code=record_failed");
        } catch {
          // 健康清理失败不能覆盖请求终态。
        }
      }
    }
    releaseProxyExecutionSlot(runtime, executionLease);
  }
}

async function main() {
  const args = parseArgs(process.argv);
  const configPath = args.config || path.join(__dirname, "config.json");
  const config = await loadConfig(configPath);
  const monitor = createMonitor();
  const probeMonitor = createProbeMonitor();

  if (args.log) {
    await mkdir(path.dirname(args.log), { recursive: true });
  }
  const logger = createLogger(
    args.log,
    createMonitorRecorder(monitor),
    config.observability.logs,
  );
  const providerPoolSharedState = createProviderPoolSharedState();
  const providerPoolRuntime = config.provider_pool?.enabled
    ? createProviderPoolRuntime(config.provider_pool, {
        configRevision: config.config_revision,
        sharedState: providerPoolSharedState,
      })
    : null;
  const providerPoolAffinityStore = createProviderPoolAffinityStore(
    config.provider_pool?.stateful_affinity || {},
  );
  const runtime = {
    config,
    configPath,
    config_update_queue: Promise.resolve(),
    providerPoolSharedState,
    providerPoolRuntime,
    providerPoolHealthRuntime: null,
    providerPoolHealthTimer: null,
    providerPoolAffinityStore,
    providerPoolAffinityTimer: null,
    logPath: args.log || null,
    logger,
    monitor,
    reasoningBehavior: createReasoningBehaviorState(),
    historicalImports: createHistoricalImportState(),
    interceptErrors: createInterceptErrorStore(),
    probeMonitor,
    paths: buildRuntimePaths(configPath, args.log || null),
    localConfigModelCache: null,
    localConfigModelCacheLoaded: false,
    stateCache: { value: null, loaded_at_ms: 0, promise: null },
    inflight_request_count: 0,
    requestConcurrency: createRequestConcurrencyState(),
    server: null,
    probeTimer: null,
    shutting_down: false,
    shutdown_promise: null,
  };
  createGatewayProviderPoolHealthRuntime(runtime);
  scheduleProviderPoolAffinityCleanup(runtime);
  const handleShutdownSignal = () => {
    requestGatewayShutdown(runtime, 0);
  };
  process.on("SIGINT", handleShutdownSignal);
  process.on("SIGTERM", handleShutdownSignal);
  await loadInterceptErrorStore(runtime);

  const server = http.createServer(async (req, res) => {
    try {
      if (runtime.shutting_down) {
        res.writeHead(503, {
          "content-type": "application/json; charset=utf-8",
          connection: "close",
        });
        res.end(JSON.stringify({
          error: {
            message: "gateway is shutting down",
            type: "codex_retry_gateway_error",
            code: "gateway_shutting_down",
          },
        }));
        return;
      }
      await proxyRequest(runtime, req, res);
    } catch (error) {
      if (req.__codexRetryGatewayProxyTracked && !req.__codexRetryGatewayProxyOutcome) {
        runtime.monitor.failed_proxy_request_count += 1;
      }
      const upstreamFetchFailure = isRetryableUpstreamFetchError(error);
      const requestBodyLimitExceeded = error?.code === "request_body_limit_exceeded";
      if (upstreamFetchFailure) {
        logUpstreamFetchFailure(logger, req, error);
      } else if (requestBodyLimitExceeded) {
        const path = typeof req?.url === "string"
          ? normalizePath(new URL(req.url, `http://${req.headers.host || "127.0.0.1"}`).pathname)
          : "(unknown)";
        logger(
          `[gateway-reject] request body too large path=${path} limit=${runtime.config.request_body_limit_bytes} message=${error?.message || error}`,
        );
      } else {
        logger(`[error] ${error?.stack || error}`);
      }
      if (!res.headersSent) {
        const statusCode = upstreamFetchFailure
          ? 502
          : Number.isInteger(error?.statusCode)
            ? error.statusCode
            : 502;
        res.writeHead(statusCode, { "content-type": "application/json; charset=utf-8" });
        res.end(
          JSON.stringify({
            error: {
              message: upstreamFetchFailure ? "upstream fetch failed" : `${error?.message || error}`,
              type: upstreamFetchFailure ? "upstream_error" : error?.errorType || "codex_retry_gateway_error",
              code: upstreamFetchFailure ? "upstream_fetch_failed" : error?.code || "gateway_error",
            },
          }),
        );
      } else {
        res.socket?.destroy();
      }
    }
  });
  runtime.server = server;

  server.listen(config.listen_port, config.listen_host, () => {
    logger(
      `[start] codex retry gateway listening on http://${config.listen_host}:${config.listen_port} -> ${config.upstream_base_url}`,
    );
    scheduleActiveProbes(runtime);
  });
}

main().catch((error) => {
  process.stderr.write(`${error?.stack || error}\n`);
  process.exit(1);
});
