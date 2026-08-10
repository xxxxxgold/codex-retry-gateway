# build.md

## 环境要求

- Windows 需要 PowerShell 5.1+ 或 PowerShell 7+
- macOS / Linux 需要 `bash`
- Node.js 18+
- 使用历史 SQLite 导入时，PATH 中还必须有可直接执行的 `sqlite3` CLI

仓库没有 `package.json`、lockfile、编译器、Dockerfile、打包产物或 release/publish workflow。这里的“build”指直接运行、语法检查和行为验收，不存在需要先生成的应用 bundle。

## 直接运行网关

```powershell
node .\gateway.mjs --config .\config.example.json
```

## 推荐用法

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1
```

macOS / Linux:

```bash
bash ./scripts/launch-ui.sh
```

说明：

- 第一次运行会自动安装并接管当前 Codex provider
- 再次运行会先核对 provider、配置、PID 与 health：无变化且健康时零写入、零重启；停止时拉起；配置迁移时才重启
- provider 漂移时只恢复 gateway 接管；恢复备份缺失且当前 provider 指向真实上游时，会先保存该真实配置；切换 provider 时不会复用另一 provider 的备份
- PID 必须与 health 返回的 `process_id` 一致才允许停止；陈旧 PID 不会终止无关存活进程
- 手工 install 与 launch 共用恢复控制面；直接 start 也先验证 PID；新进程 health 必须回报自己的 `process_id`
- 新 child 从 PID 写入开始进入 start 清理事务；写入/启动验证失败时自行终止，确认退出后才清理仍指向该 child 的 PID 文件
- `config.json` 丢失但旧 gateway 健康时会从状态接口恢复运行时配置；目录型恢复点会在停机前被拒绝
- stop/restore 遇到缺失配置时会从 state 地址恢复进程身份；空、死亡或无效 PID 会清理，只有存活但无法证明属于 gateway 的 PID 才保留并拒绝误杀
- 配置迁移启动失败会恢复旧文件，并在迁移前实例健康时按旧配置重新拉起
- 不依赖 `cc-switch` 安装本体，也不依赖 `cc-switch` 路由模式
- macOS / Linux 入口依赖 `bash` 和 `Node.js 18+`
- 推荐显式使用 `bash ...sh`，避免跨平台复制后可执行位丢失

## 只启动不自动开浏览器

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1 -NoOpen
```

```bash
bash ./scripts/launch-ui.sh --no-open
```

## 手工安装入口

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install-for-current-provider.ps1
```

macOS / Linux:

```bash
bash ./scripts/install-for-current-provider.sh
```

## 恢复原配置

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\restore-codex-config.ps1
```

macOS / Linux:

```bash
bash ./scripts/restore-codex-config.sh
```

## 打开管理页面

```text
http://127.0.0.1:4610/__codex_retry_gateway/ui
```

页面支持：

- 打开 TG 群入口：`https://t.me/AI_INPUT_IM`
- 查看当前接管状态
- 查看最近 100 条代理请求的准备/运行/完成/失败状态、拦截与恢复结果、HTTP、attempt/retry、token、输出 TPS 和耗时；点击请求查看最近 25 次 attempt 详情。页面显示条数可设置为 `1-100`，偏好保存在浏览器本地，敏感 query 值会脱敏
- 查看本次启动以来的实时日志
- 查看当前规则命中总数、实际拦截总数与实际拦截占比
- 查看 reasoning 行为统计大盘、高频 token 排行、候选特征组合与最近样本
- 查看 reasoning 统计里的按模型家族、按思考等级、按模型家族+思考等级分桶
- 按统一 Profile 运行 reasoning 特征分析，展示 `analysis_value`、`conclusion`、字段覆盖率、候选摘要和基线对比
- 导出 reasoning 行为统计 JSON / CSV
- 启动历史导入预检并分析后台任务，先判断历史数据是否具备 reasoning 行为特征分析价值
- 管理页热更新 `intercept_rule_mode` / `reasoning_match_mode` / `reasoning_equals` / `stream_action` / `endpoints` / `non_stream_status_code` / `guard_retry_attempts` / `capacity_retry` / `http_429_retry` / `upstream_unavailable_retry` / `http_4xx_retry` / `http_5xx_retry` / `error_message_retry` / `latency_guard` / `log_match`
- `continuation_marker_text` 支持配置/API 保存，当前管理页不单独提供输入框
- 一键恢复 Codex 原设置并关闭 gateway

安全边界：以上管理页面和 API 当前没有认证、授权、Origin/CSRF 校验或 CSP，只允许可信单用户 loopback 使用。不要使用非 loopback 监听、Docker/端口映射、反向代理、隧道或远程转发暴露；反向代理本身不能补齐这些控制。状态接口还会返回 upstream 和本机绝对路径，请求详情会返回每侧最多 `64 KiB` 的未脱敏请求/响应正文，历史导入 `source_paths` 只能由受信任操作者提供。

拦截规则模式说明：

- `reasoning_tokens` 是默认并推荐的稳定主规则；默认 `reasoning_match_mode=formula_518n_minus_2`，会匹配 `516、1034、1552、2070...` 等所有符合公式的值。
- `reasoning_match_mode=manual` 会切回手动 `reasoning_equals` 列表；公式模式下 `reasoning_equals` 只保留为回退/参考列表。
- `final_answer_only_high_xhigh` 是实验收窄规则，仅在 `reasoning.effort=high/xhigh` 下拦截 `final answer only + commentary not observed + no tool call + no reasoning item`，且 `reasoning_tokens=null/缺失` 或非 0 的响应结构；普通 `reasoning_tokens=0` 只观察落盘，不触发该实验规则。它可能漏掉仍影响正确性的 516 样本，不建议替代默认 516/1034/1552 主拦截。
- `none` 不使用 reasoning 规则，直接透传正常流式响应并继续全量采集；六组错误策略与响应超时仍可独立叠加。
- 三个规则模式三选一；`intercept_streaming` / `intercept_non_streaming` 只控制命中当前 reasoning 规则后是否真正拦截。
- `stream_action=continuation_recovery` 是流式命中动作，不是拦截规则；仅在 `reasoning_tokens` 主规则命中时，对 `/responses` 与 `/v1/responses` 的流式响应尝试内部续写。`final_answer_only_high_xhigh` 实验规则不触发安全续写，只共用 `guard_retry_attempts` 做普通内部重试/最终拦截。续写请求会删除 `previous_response_id`，只显式 replay 原始 input 并追加 `phase=commentary` 标记，默认不自动请求 `reasoning.encrypted_content`，续写 replay 会过滤原始 input 中的 reasoning item / `encrypted_content`，安全模式下即使原请求显式 include 且本轮未命中，也会在所有下游响应体和本地请求摘要中剥离 `encrypted_content`，包括 Capacity/429 透传错误体；也不 replay 命中轮 encrypted reasoning item，不限定特定 token 公式。
- `guard_retry_attempts` 默认 `5`，是 reasoning 普通重试、Responses 续写恢复与首 progress 超时的共享内部追加尝试预算；六组错误策略分别使用自己的 `max_retries`。
- `stream_action=continuation_recovery` 复用 `guard_retry_attempts` 控制最大安全续写次数；安全续写后的后续轮如果再次命中，会继续安全续写，耗尽后仍命中才返回拦截状态；各命中轮 lifecycle / reasoning item / tentative final answer / message / tool call / convenience `output_text` 不透给客户端，最终下游 SSE 以干净完成轮的 lifecycle 为准。
- `remote_compaction_v2` 只是 beta feature 标记，不单独识别为压缩请求；只有显式 `context_compaction` 且 `reasoning_tokens=0` 的响应会豁免，`516/1034/1552` 等命中值仍按当前规则处理并受 `guard_retry_attempts` 控制。
- 管理页只展示 `capacity_retry`、`http_429_retry`、`upstream_unavailable_retry`、`http_4xx_retry`、`http_5xx_retry`、`error_message_retry` 六组配置；每组都有 `enabled`、`max_retries`、`interval_ms`。Capacity 默认开启 `5` 次，其余默认关闭 `3` 次，默认间隔均为 `1000ms`。
- 分类顺序固定为 Capacity -> HTTP 429 -> HTTP 502/503 -> 其它 4xx -> 其它 5xx -> 结构化 `error.message`。非 Capacity 的 502/503 只按状态码分类；兜底只读取受支持 JSON/SSE 结构中的 `error.message`。
- 普通代理不得在单个 attempt 内隐藏 transport 补偿。每次真实 `fetch` 都必须形成独立 attempt；命中 `endpoints` 的 `TypeError("fetch failed")` 复用 `upstream_unavailable_retry.enabled/max_retries/interval_ms`，但保持 `upstream_http_status=null`。列表外路径、策略关闭或预算耗尽时不再派发并返回稳定 `502/upstream_error/upstream_fetch_failed`。transport attempt 结束后立即关闭其首 progress 窗口，配置化等待不得被旧 attempt 的 first-progress timer 中断或误消耗 `guard_retry_attempts`。
- 旧 `capacity_error_action`、`http_429_action`、`retry_upstream_capacity_errors` 只保留给旧配置/API 迁移，不在新管理页显示。新对象决定是否重试，旧动作只保留耗尽后透传/502 的兼容终态，写盘重启后语义不得降级；新旧字段全部缺失时直接使用声明默认对象。
- `latency_guard` 默认关闭；首个有效输出超时可直接 502 或按共享预算重试后 502，总 deadline 跨 attempt 不重置。已经透传后不能改写 502，只能断连并落盘。
- `endpoints` 同时限定 reasoning、六组错误策略与 latency guard；列表外路径必须全部旁路这些策略。
- 两个 latency 阈值和六组 `interval_ms` 只接受 `0..2_147_483_647` 的整数；固定等待中命中总 deadline 必须复用当前 attempt 返回 timeout 502，不能静默结束或重复落盘。
- timer 回调不是 deadline 的唯一真源；非流式 JSON/脱敏、流式 SSE/结构解析、每个 chunk、EOF、reader 异常、retry 派发与客户端写入前都必须按绝对时间复核。流式 chunk 必须先收口检查上限，再按 total、first-progress 顺序复核；测试要让前几个 lifecycle 在 deadline 前到达、后续 lifecycle 首次跨线，不能只测首 chunk 已过期。
- reader 发生预期终止时，模型归档、日志、错误体和可撤回 header copy 完成后，必须在 `writeHead` 或前导缓冲 flush 前再次按 `total -> first-progress` 复核；跨线后只能落 timeout 结果，不能返回普通 termination 502 或 lifecycle 200。
- `client_first_write_at_ms` 表示真实客户端写入时刻，必须在 header copy 与 `writeHead` 完成后、紧邻 `res.write()` 记录；不得复用上游 chunk 到达或缓冲 flush 开始时间，也不得早于 `client_headers_sent_at_ms`。
- 六组错误策略、transport failure、reasoning、续写和首 progress retry 共用统一 pending 派发闸门；header/request 等同步准备必须在最终 deadline 复核和 current 首 progress 计时之前完成，真实 fetch 启动后才增加对应预算、代理总数和 active。旧 attempt 的结束时间/日志范围在 retry 决策时捕获，下一 fetch 启动并让出两个有界事件循环轮次后立即落盘，不得等待下一响应头。过期分支不得保留新 attempt 样本。
- 六组策略的 trigger 在分类时计数，retry/pass-through/502 在动作确定时分别计数；固定等待被客户端断连或 total deadline 中断时，trigger 仍必须保留且 retry 不得增加。
- Windows canonical 配置比较必须保留字符串、数字、布尔数组的值和顺序，同时只忽略对象键顺序。
- SSE framing 必须覆盖字段名与 JSON 跨 chunk、fallback 后尾随候选、独立/同块/UTF-8 字节级跨 chunk 的 BOM、首个事件即超大的误标候选、LF/CR/CRLF 混合空行和 EOF 纯 CR 终态；检查上限优先于同一 chunk 中迟到的 first-progress timeout；reasoning 保护下的超大事件在未写响应时返回专用 502，在已写响应时 fail-closed 断连；EOF 才命中的 disconnect 规则也必须实际断连。
- 每个真实 fetch 已启动的 attempt 必须且只能归入 inspected、bypassed、failed 或 active；未派发候选不得增加 inspected 或持久化伪 attempt，模型洞察每个 attempt 只提交一次；已有前序 inspected attempt 时，后续 fetch failure 仍单独增加 failed，保持 `total = inspected + bypassed + failed + active`。
- none + latency guard 的首 progress 前导缓冲是严格 `1MiB` 硬上限；越界 chunk 不能先进入缓冲数组。
- `capacity_retry` 与 `http_429_retry` 是是否重试、次数和间隔的新配置真源；旧动作字段只用于兼容迁移和保留耗尽后 502 终态。

reasoning 统计落盘说明：

- 代码层已实现 reasoning analytics，但当前正在运行的旧 gateway 进程不一定已经加载新代码。
- 如果 `GET /__codex_retry_gateway/api/analytics/reasoning` 返回上游 HTML 或非 JSON，说明需要在合适窗口重启或重新拉起 gateway 后再验证。
- 不要在正在承载重要 Codex 会话时贸然重启路由进程；先确认可以中断再操作。
- 每次请求都会尽量记录详细样本，不只记录最终透传成功的请求。
- 已覆盖：
  - 正常透传样本
  - 命中规则但仅观察样本
  - 最终被 gateway 拦截样本
  - gateway 内部重试样本
  - 未纳入检查但被旁路透传的请求样本
  - Codex `remote_compaction_v2` 上下文压缩样本
  - 上游 `fetch failed` 失败样本
  - 本地请求体超限拒绝样本
- 单样本会尽量保留：
  - 请求模型、模型家族、`reasoning.effort`
  - 请求类型 `request_kind`、拦截豁免原因 `intercept_exempt_reason`
  - 本地期望模型 / 上游声明模型 / 流式声明模型 / 最终响应模型
  - 请求摘要、请求体大小、请求体哈希、截断后的部分请求预览
  - token、耗时、TPS、响应结构特征
  - 命中规则、是否拦截、最终动作、上游状态、客户端状态
  - 截断后的失败摘要或响应摘要
- 导出脱敏要求：
  - 不导出 Authorization、Cookie、Set-Cookie、完整请求体、完整响应体。
  - 请求预览建议上限 `500` 字符。
  - 失败摘要、响应摘要和错误消息建议上限 `320` 字符。
  - CSV 优先导出结构字段、数值字段和状态字段。

历史导入分析说明：

- 历史导入独立于实时 reasoning analytics，不会把历史大文件完整写入 `reasoning-behavior-YYYY-MM-DD.json`。
- 默认发现本机 `%USERPROFILE%\.cc-switch\cc-switch.db`、`%USERPROFILE%\.codex\sqlite\logs_2.sqlite`、`%USERPROFILE%\.codex\logs_2.sqlite` 和 `%USERPROFILE%\.codex\sessions`。
- 如果请求体传入 `source_paths`，只分析指定路径，不混入默认真实大库，便于测试和分段导入。
- 历史导入先执行 preflight；缺少 `reasoning_tokens`、`final_answer_only`、`commentary_observed` 等核心字段时，标记 `no_analysis_value` 并停止候选特征分析。
- CC Switch / Codex logs SQLite 使用聚合 SQL；session JSONL 第一版只做文件级索引和 top 大文件，不深解析完整会话正文。
- 输出摘要写入 `<state_root>\analytics\imports\<job_id>\summary.json`，UI 只轮询任务进度和摘要。

并发与日志说明：

- gateway 是本机 Node.js 单进程异步代理，适合 Codex 本地路由和少量并发请求。
- 日志在同一进程内通过单个 `WriteStream` 追加写入；当前模型下不会多进程抢写同一个日志文件。
- 严格流式拦截会缓存 SSE，请求体也会先读入内存；高并发或大响应场景需要额外压测、日志轮转和内存上限治理。

## 本地验证

`scripts/test-gateway-e2e.mjs` 可通过 `SQLITE3_EXE` 指定创建 SQLite 测试夹具时使用的 CLI，但 gateway 子进程仍按命令名 `sqlite3` 从 PATH 查找运行时依赖。因此，完整历史导入 E2E 仍要求 PATH 中可用的 `sqlite3`。测试入口都应使用临时目录和动态端口；仍按下面顺序串行运行，不要同时运行 `.ps1` 包装和其对应 `.mjs`。

直接运行 Node 测试入口：

```powershell
node .\test\test-request-links.mjs
node .\test\test-upstream-error-policy.mjs
node .\test\test-pre-dispatch-client-disconnect.mjs
node .\scripts\test-gateway-e2e.mjs
node .\scripts\test-install-restore.mjs
node .\scripts\test-launch-ui.mjs
node .\scripts\test-launch-ui-unix.mjs
node --check .\gateway.mjs
node --check .\scripts\admin-lib.mjs
node --check .\test\test-request-links.mjs
node --check .\test\test-upstream-error-policy.mjs
node --check .\test\test-pre-dispatch-client-disconnect.mjs
node --check .\scripts\test-gateway-e2e.mjs
node --check .\scripts\test-install-restore.mjs
node --check .\scripts\test-launch-ui.mjs
node --check .\scripts\test-launch-ui-unix.mjs
git diff --check
```

这些 E2E 会创建和清理临时 gateway、PID 文件与健康端口，必须按上面顺序串行执行，不要并行运行 `test-launch-ui.mjs` 与其它进程生命周期测试。`test-upstream-error-policy.mjs` 使用独立假上游验证任意非 Capacity 502/503、其它 4xx/5xx、根层与嵌套 `error.message`、SSE `response.failed`/`event:error`、Capacity/429 优先级、六组独立预算、固定间隔、耗尽透传原正文、已写流式内容后禁止重放，以及 transport `fetch failed` 在策略关闭、1/2 次配置重试、耗尽、列表外路径、等待中断连和 deadline 无法容纳间隔时的真实 attempt/failed/metrics 契约；同时覆盖 request-link 终态、配置 API 部分更新、稀疏配置默认值、旧 502 动作重启保持、六组管理页开关/禁用联动/保存 payload/服务端回填/摘要行为和规则卡片可收缩 CSS 布局契约。测试默认使用动态空闲端口并拒绝 `4610`，同时校验 health 的 `process_id`。`test-install-restore.mjs` 还覆盖 Windows 旧策略迁移时超过 Int32 的安全整数预算。`test-pre-dispatch-client-disconnect.mjs` 通过临时 preload 只延迟一次本地 `state.json` 读取，验证客户端在真实 fetch 前断开时，上游请求、代理总数、active、attempt 和 retry 均不增加，请求链接仍按 `client_disconnected` 收口。`test-request-links.mjs` 覆盖 preparing/running/completed/failed、Responses/Chat Completions 的 input、cached input、cache creation、reasoning、output、total Token、列表输入扣除缓存、缺失 Token 子字段省略、双 HTTP 标签与三表统一列顺序、请求表并发取同一 request-links 快照且不被 status attempt 指标覆盖、TPS、429 与 transport 配置化重试的逐 attempt 详情、429 重试恢复与耗尽透传失败状态、413 本地拒绝、详情 API、请求/响应正文未脱敏展示与 64 KiB 截断、JSON/SSE `data:` 格式化、英文 Token/max 文案、100 条滚动上限、正在请求条目优先保留和中文 UI 结构；默认使用动态空闲端口，也可通过 `REQUEST_LINKS_TEST_PORT=4611` 固定到隔离端口，且会明确拒绝 `4610` 并校验 health 的 `process_id` 必须属于本次测试子进程。可见浏览器夹具使用 `REQUEST_LINKS_TEST_HOLD=1`；再加 `REQUEST_LINKS_TEST_STOP_BEFORE_READY=1` 可自动验证 stop 在 HOLD 回调安装前到达时仍能正常释放并退出。如果系统有多个 Node 版本，先用 `Get-Command node` 和 `node --version` 确认实际运行的是 Node.js 18+；不要把某台机器的 Codex runtime 绝对路径写进共享命令。

涉及 PowerShell 变更时继续执行 AST 解析：

```powershell
$files = git ls-files '*.ps1'
foreach ($file in $files) {
  $tokens = $null
  $errors = $null
  [void][System.Management.Automation.Language.Parser]::ParseFile((Resolve-Path -LiteralPath $file), [ref]$tokens, [ref]$errors)
  if ($errors.Count -gt 0) { throw "$file PowerShell AST 解析失败: $($errors[0].Message)" }
}
```

PowerShell 包装入口：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\test-launch-ui.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\test-launch-ui-unix.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\test-gateway-e2e.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\test-install-restore.ps1
```

## GitHub Actions 按需验证

- 工作流：`.github/workflows/macos-smoke.yml`
- 目的：在 `macos-latest` runner 上补一层真实 macOS / Unix 入口冒烟
- YAML trigger：push 到 `main` / `codex/**`，以及 `pull_request`；没有 `workflow_dispatch`
- 远端状态（2026-08-08 GitHub API）：上游 `nonononull/codex-retry-gateway` 为 `disabled_manually`；当前 fork `xxxxxgold/codex-retry-gateway` 返回已注册 workflow 数为 `0`
- 远端状态会变化；重新启用后由下一次符合条件的 push/PR 触发，不能把“文件中有 trigger”和“远端当前启用”混为一件事
- 当前命令：

```bash
node ./scripts/test-launch-ui-unix.mjs
```

## 本机真实验证命令

以下命令会访问当前 `127.0.0.1:4610` 上实际运行的 gateway，只作为可选实机验证；需要维护窗口，不属于 PR 合并前必跑项，也不要在承载重要 Codex 会话时贸然执行重启/切换类操作。

这些命令只验证当前进程的 HTTP/JSON 契约，不验证管理面认证、CSRF、CSP 或公网部署安全；当前实现也不支持这些部署形态。

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/health'
```

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/ui'
```

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning'
```

成功标准：

- HTTP 状态为 `200`。
- 响应 `Content-Type` 是 JSON 或正文可解析为 JSON。
- JSON 中包含 `ok: true`、`summary`、`top_reasoning_tokens`、`candidate_patterns`、`recent_samples`。
- JSON 中包含 `schema_version: 3`、`analytics_ready: true`、`analytics_started_at`、`analytics_state_root` 这类机器可判定信号。
- 如果返回 HTML，表示当前运行实例不是已加载 analytics 的新版 gateway。

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/export?format=json'
```

成功标准：

- HTTP 状态为 `200`。
- JSON 中包含 `schema_version`、`exported_at`、`summary`、`samples`。
- JSON 中包含 `analytics_ready: true`。
- 不应包含完整 prompt、完整 answer 或 Authorization。
- `31` 天以内保持同步导出；`32` 天及以上应返回 `202` 并创建后台导出任务。
- 当前实现没有导出日期跨度硬上限或 active job 并发配额；只在受信任 loopback 环境使用合理范围，不能把后台化等同于资源隔离。
- 后台导出任务应按日期分段处理，UI 显示进度条和“可以继续正常使用 gateway”的提醒，完成后提供下载链接。

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/export?format=csv'
```

成功标准：

- HTTP 状态为 `200`。
- CSV 表头至少包含 `sample_id`、`gateway_request_id`、`request_kind`、`intercept_exempt_reason`、`request_reasoning_effort`、`reasoning_tokens`、`duration_total_ms`、`output_tps`、`commentary_observed`、`client_http_status`、`policy_trigger`、`policy_action`、`retry_trigger`、`retry_delay_ms`、`timeout_phase`、`timeout_limit_ms`、`response_forwarding_started`。

时间段观测示例：

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning?date_from=2026-06-29&date_to=2026-06-30'
```

```powershell
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/export?format=json&date_from=2026-06-29&date_to=2026-06-30'
```

reasoning 特征分析示例：

```powershell
$body = @{
  filters = @{
    include_retries = $true
    include_blocked = $true
  }
  conditions = @{
    reasoning_tokens = @(516)
    final_answer_only = $true
    commentary_not_observed = $true
    time_normalization_deviation = 'high'
  }
} | ConvertTo-Json -Depth 6
Invoke-RestMethod -Method Post -ContentType 'application/json' -Body $body -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/analyze'
```

成功标准：

- HTTP 状态为 `200`。
- JSON 中包含 `analysis_profile=516_candidate_review_v1`。
- JSON 中包含 `analysis_value`、`conclusion`、`field_coverage`、`candidate_summary`、`baseline_comparison`。
- 结论只表示候选复盘等级，不修改现有拦截规则。

落盘文件检查：

```powershell
Get-ChildItem (Join-Path $env:USERPROFILE '.codex-retry-gateway\analytics') -Filter 'reasoning-behavior-*.json'
```

成功标准：

- 重启并产生请求后，目录里出现 `reasoning-behavior-YYYY-MM-DD.json`。
- 文件内 `schema_version` 为 `3`。
- `samples` 中能看到模型、模型家族、`request_reasoning_effort`、token、耗时、TPS、状态、重试、策略动作、客户端首写和 timeout 字段。

反例验证口径：

- 旧进程返回 HTML 或非 JSON 时，不能视为 analytics 已激活。
- 缺少 `schema_version` 或 analytics ready 信号时，只能视为部分可用，不能视为完整激活。
- 大时间段观测查询超过 `7` 天时，应返回 `degraded=true` 和 `degrade_reason=date_range_too_large`，不能全量深解析到卡死。
- JSON / CSV 导出超过 `31` 天时，不应阻塞 UI 或代理主链路；应返回 `202`、`background_export=true` 和 `export_job.job_id`，由前端轮询任务进度并在完成后下载。

后台导出任务检查示例：

```powershell
$job = Invoke-RestMethod -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/export?format=json&date_from=2026-01-01&date_to=2026-03-15'
$job.export_job
Invoke-RestMethod -UseBasicParsing "http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/reasoning/export/jobs/$($job.export_job.job_id)"
```

成功标准：

- 创建请求返回 HTTP `202`。
- `export_job.progress.total_days` 等于选择的本地日期天数。
- `processed_days` 会随后台处理推进，完成后 `status=completed`。
- 完成后 `download_url` 指向 `/api/analytics/reasoning/export/jobs/<job_id>/download`。
- 导出期间普通代理请求不需要等待该任务完成。

历史导入分析任务检查示例：

请求中的 `source_paths` 会解析为本机绝对路径并读取固定 SQLite 聚合或 session 文件元数据，只能用于受控本机测试/分析，不接受非受信任输入。

```powershell
$job = Invoke-RestMethod -Method Post -ContentType 'application/json' -Body '{}' -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/imports/run'
$job.import_job
Invoke-RestMethod -UseBasicParsing "http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/imports/jobs/$($job.import_job.job_id)"
Invoke-RestMethod -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/imports/latest'
Invoke-RestMethod -Method Post -ContentType 'application/json' -Body (@{ job_id = $job.import_job.job_id } | ConvertTo-Json) -UseBasicParsing 'http://127.0.0.1:4610/__codex_retry_gateway/api/analytics/imports/analyze'
```

成功标准：

- 创建请求返回 HTTP `202`。
- `import_job.progress.total_sources` 表示本次发现或指定的数据源数。
- 任务完成后 `status=completed`，`preflight.analysis_value` 为 `valuable`、`partial` 或 `no_analysis_value`。
- `feature_analysis` 中包含 `analysis_profile`、`analysis_value`、`conclusion`、`field_coverage`、`candidate_summary` 和 `baseline_comparison`。
- `no_analysis_value` 表示历史源缺核心字段，应放弃候选特征分析；此时可以保留轻量摘要，但不要求展示 CC Switch 模型深聚合。
- `valuable` 或 `partial` 时，`summary` 中包含请求量、token、日志行数、session 文件数等摘要，且仍不读取完整 prompt、完整 answer、Authorization 或 Cookie。
- 导入期间普通代理请求不需要等待该任务完成。

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1 -NoOpen
```

```powershell
$auth = Get-Content -Raw (Join-Path $env:USERPROFILE '.codex\auth.json') | ConvertFrom-Json
$headers = @{ Authorization = "Bearer $($auth.OPENAI_API_KEY)" }
Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:4610/v1/models' -Headers $headers
```

```powershell
codex exec --ephemeral --skip-git-repo-check --color never --dangerously-bypass-approvals-and-sandbox -m gpt-5.4-mini -C $env:TEMP --output-last-message (Join-Path $env:TEMP 'codex-retry-gateway-clean-smoke.txt') '只回复OK'
```

```bash
bash ./scripts/launch-ui.sh --no-open
```
