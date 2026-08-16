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
.\start.cmd
```

`start.cmd` 与 `stop.cmd` 分别固定调用 `scripts\one-click-gateway.ps1 -Action Start|Stop`。CMD 只负责 PowerShell 选择、参数转发和退出码传递；一键控制器只恢复证据完整的缺失 state/PID，再委托 `launch-ui.ps1` / `restore-codex-config.ps1`。高级用法仍可直接执行对应的 PowerShell 核心脚本。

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
.\start.cmd -NoOpen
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
.\stop.cmd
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
- 查看进程内请求的准备/运行/完成/失败状态、拦截与恢复结果、HTTP、attempt/retry、token、输出 TPS 和耗时；终态历史仍最多保留最近 100 条，排队/准备/运行项不会被历史裁剪。页面在“正在请求”下方单独展示分页的“排队中”列表，显示 FIFO 位置、等待时长和入队时间；点击执行/终态请求可查看最近 25 次 attempt 详情。页面不再提供或持久化显示条数筛选，敏感 query 值会脱敏；正文截断时明确显示已保留字节数和原始总字节数
- 查看最近 7 天、全局最多 2000 条的 gateway 拦截报错；按 Codex session 聚合并展开结构化 attempt 明细。含 gateway 实际接管的上游 JSON/SSE 错误预览时，可点“查看返回”查看每条最多 `64 KiB` 的未脱敏前缀、原始字节数、截断和传输结束状态；写盘异常时不影响代理主链
- 查看本次启动以来的实时日志
- 分开查看 reasoning 规则的降智拦截总数/占比，以及流式/非流式错误重试拦截次数
- 管理 provider/account、priority、weight、四级并发、Provider 内精确模型改写、state namespace 和 write-only Bearer credential 操作
- 切换 `priority_overflow` / `weighted_share`，设置真实 fetch 与 provider/account hard cap、切换预算和 `1..100` admission waiter 上限
- 独立开关 cooldown、circuit breaker、模型路由与 Responses affinity；查看 inflight、dispatch waiting、cooldown、breaker、half-open、恢复和 draining
- 对精确 provider/account/route scope 立即解除 cooldown 或 breaker；解除进入单探针 half-open，不提供 reset-all
- 查看 reasoning 行为统计大盘、高频 token 排行、候选特征组合与最近样本
- 查看 reasoning 统计里的按模型家族、按思考等级、按模型家族+思考等级分桶
- 按统一 Profile 运行 reasoning 特征分析，展示 `analysis_value`、`conclusion`、字段覆盖率、候选摘要和基线对比
- 导出 reasoning 行为统计 JSON / CSV
- 启动历史导入预检并分析后台任务，先判断历史数据是否具备 reasoning 行为特征分析价值
- 管理页热更新 `provider_pool` / `intercept_rule_mode` / `reasoning_match_mode` / `reasoning_equals` / `stream_action` / `endpoints` / `max_concurrent_requests_enabled` / `max_concurrent_requests` / `non_stream_status_code` / `guard_retry_attempts` / `capacity_retry` / `http_429_retry` / `upstream_unavailable_retry` / `http_4xx_retry` / `http_5xx_retry` / `error_message_retry` / `latency_guard` / `log_match`；provider-pool 保存使用 `expected_revision` CAS、完整 public snapshot 和逐账号 `keep|replace|clear`
- `continuation_marker_text` 支持配置/API 保存，当前管理页不单独提供输入框
- 一键恢复 Codex 原设置并关闭 gateway

安全边界：以上管理读取 API 当前没有认证或授权，页面也没有 CSP。管理写操作要求 loopback peer；浏览器携带 `Origin` 时必须精确匹配当前 loopback host/port，CLI 不带 `Origin` 仍可调用，所以不能把它宣传成完整认证或通用 CSRF 防护。只允许可信单用户 loopback 使用。不要使用非 loopback 监听、Docker/端口映射、反向代理、隧道或远程转发暴露；反向代理本身不能补齐这些控制。状态接口还会返回 upstream 和本机绝对路径，请求详情会返回每侧最多 `64 KiB` 的未脱敏请求/最终客户端响应正文；拦截报错会额外持久化 gateway 实际接管的上游错误 JSON/SSE 前缀，每条最多 `64 KiB`。历史导入 `source_paths` 只能由受信任操作者提供。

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
- 管理页只展示 `capacity_retry`、`http_429_retry`、`upstream_unavailable_retry`、`http_4xx_retry`、`http_5xx_retry`、`error_message_retry` 六组配置；每组都有 `enabled`、`max_retries`、`interval_ms`。六组默认全部开启；前五组默认重试 `36000` 次，`error_message_retry` 默认重试 `10` 次，默认间隔均为 `30000ms`。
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
- 默认 `observability.persistence_mode=lightweight`，实时 analytics 与拦截错误只留在内存，重启后清空，不会逐请求读写日文件或 `intercept-errors.json`。
- 管理页“拦截规则 -> 观测存储与日志”可保存 `lightweight` / `audit` 模式，并以条数、MB、KB、秒为单位配置三组批量阈值、内存上限和日志轮转限制；保存成功后会热更新当前 gateway，不需要重启。配置 API 会拒绝非法或冲突阈值，不会静默忽略。
- 配置保存会在单一队列内基于最新 runtime 配置合并局部更新，`config.json` 使用同目录临时文件加原子替换；写盘失败返回 `500 config_write_failed`，不会覆盖 runtime 或暴露底层路径。lightweight 模式下调 analytics / 拦截错误内存上限会立即裁剪既有超额内存数据。
- 需要跨重启保留时改用 `audit`：analytics 在 `100` 条、`32MB`、`10s` 任一阈值达到时按日期串行批量写入；拦截错误在 `20` 条、`1MB`、`2s` 任一阈值达到时批量写入。纯内存切换到 audit 时会先合并既有拦截错误快照，并把本次内存数据安排写入。写入使用同目录临时文件加原子替换，写失败会有退避重试且不影响代理响应。
- audit 模式默认 analytics 待写内存最多 `64MB`、拦截错误最多 `16MB`；可分别调高到 `256MB`、`64MB`，但不建议把批次长期堆到数百 MB，以免单次 JSON 合并、内存峰值和异常退出损失变大。
- `state.json` 是安装/恢复的状态账本，不是 analytics；管理页与普通请求读取 runtime identity 时有约 `3s` single-flight 缓存，避免每次页面刷新都重新读取 `state.json` 和 Codex `config.toml`。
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

动态供应商池说明：

- `provider_pool.enabled=false` 保持单 `upstream_base_url` 与客户端 Authorization 的 legacy 行为。开启后只接管 Responses/Chat Completions 的 root 与 `/v1` 四条路径；其它普通路径返回 `404 provider_pool_endpoint_unsupported`。
- Pool 模式只允许 loopback。每次真实 fetch 都删除客户端 `authorization` / `proxy-authorization` 等受管认证 header 和 Cookie，再注入 selected account 的 Bearer credential；Pool lease response 删除 Set-Cookie，legacy 模式正向保留 Cookie/Set-Cookie。status/config/UI/log 不得返回 raw credential；上游回显 selected key 时在任何 parser/观测/客户端写出前替换，替换边界新合成的完整 key 继续移除，并删除失效的长度、digest、validator 与 range header。Pool 上游 `206 Partial Content` 会先取消正文，再返回 `502 provider_pool_partial_content_unsupported`，不改成 `200`、不隐式切换候选。
- `priority_overflow` 按 priority 数值从小到大溢出；同 tier 使用 provider normalized least-load 与成功 grant 后的稳定轮转。`weighted_share` 使用 fixed-point recovery SWRR，只有 reservation 成功才提交 credit；冷却/熔断候选立即移除并对剩余候选重新归一，恢复只影响未来 dispatch。
- logical request、global fetch、provider、account 是四套独立 lease。retry wait 只持 logical lease；真实 fetch lease 覆盖 non-stream 完整 body 或 SSE clean EOF/cancel cleanup，主动 cancel/abort 等待完成或最多 1000ms 的有界 cleanup 点，并在 retry delay 前幂等释放。
- cooldown 与 circuit breaker 独立开关，人工解除进入单探针 half-open。`provider_pool.model_routing.enabled` 同时控制两层路由：根级 `provider_rules` 先以大小写敏感 exact model 选择 Provider tier，候选 Provider 再执行本地 exact model 改写；关闭时两层都不介入。
- `exclusive` 只允许规则列出的 Provider；`fallback` 在列出的 `preferred` 候选全部因静态条件、容量、健康或本轮排除不可调度后，才进入未列 Provider 的 `fallback` tier。`provider_ids` 数组顺序不表示 priority/weight；tier 收敛后再复用既有 priority/SWRR。每次 attempt 都从 immutable requested model 重新计算本地 route，禁止链式改写。
- 无状态请求在 delivery commit 前遇到结构化 auth/model/capacity、429、408/425、5xx、HTTP 200 SSE 中可归类的结构化 failure 或写前断流时，可使用独立 switch budget 快切其它 candidate；任意 `response.failed` 本身不触发快切。switch 不消耗六组 policy/guard retry，已输出 progress 后只记录 future health，不重放。
- Responses SSE 只有 HTTP 2xx、`response.completed`、无 failed/incomplete/inspection 残留、clean EOF 且 client 未 abort 时才 bind 并记 health success；`[DONE]` 只是可选 framing。
- Responses affinity 只在进程内维护；省略 `state_scope_id` 时默认 account ID，只有显式相同 scope 才共享状态域。有效 hit 优先于全局规则，固定 provider/account/route/routed model 并记录 `affinity/null/null`；miss/stale discovery 才按当前规则，且原样保留 `previous_response_id`。weighted discovery 与下一普通 SWRR grant 同序但不消耗真实 credit。只有明确 state-not-found 才进入下一状态域，全部不识别时返回 `409 response_affinity_unresolved`。
- 每个真实 attempt 的 `provider_rule_id/provider_rule_mode/provider_rule_tier` 进入 request-link 详情和 status recent samples；tier 只允许 `exclusive|preferred|fallback|default|affinity` 且永不为 `null`，`default|affinity` 的 ID/mode 必须为 `null`。
- provider-pool config 保存先校验完整 `provider_rules`、`expected_revision` 和每账号 credential op，再原子写 raw `config.json`、发布 immutable runtime snapshot 并唤醒 scheduler。规则热更新、降 cap、换 key、禁用/删除资源只影响未来 dispatch、waiter/retry 和新 discovery，不抢占在途 lease/fetch/SSE，也不因 rule metadata 轮换 runtime/health/Affinity identity。

并发与日志说明：

- gateway 是本机 Node.js 单进程异步代理，适合 Codex 本地路由和少量并发请求。
- 默认 `max_concurrent_requests_enabled=true`、`max_concurrent_requests=15`。开启时普通代理外层请求按全局 FIFO 获取 `1..64` 个执行槽位；已有 waiter 时新请求不会插队。关闭时表示不限并发，保留数值并立即按 FIFO 排空既有 waiter。
- 一个槽位覆盖获准后的整条外层请求链，包含 transport、错误策略、reasoning/续写重试和 retry wait；不按每次上游 attempt 重新计数或释放。health、正确的管理 UI/API 和主动探针绕过闸门，普通 bypass 路径仍受控制。
- 排队位于 request-link 创建后、完整请求体读取前，因此任意长度 waiter 不预读正文、不创建 upstream attempt，也不增加 attempt 级总数或 active 指标。排队客户端断开以 `client_disconnected`、零 attempt 收口；关闭开始时 queued waiter 先收到稳定 `503 gateway_shutting_down`。
- admission waiter 默认上限为 `100`，可在 `1..100` 内调低；已满时溢出请求立即返回 `503 gateway_queue_full`，零完整 body 预读、零 attempt、零 upstream。已接纳 waiter 没有 gateway timeout，但客户端/中间代理/OS 断开或 shutdown 仍可终止。`/api/request-links` 使用 `queue_offset` / `queue_limit` 分页，并区分 `admission_queued`、`preparing`、`dispatch_waiting`、`running`、`retry_waiting` 与终态。
- 日志在同一进程内通过单个 `WriteStream` 追加写入；当前模型下不会多进程抢写同一个日志文件。
- 日志默认先进入内存 batch，累计 `64KB` 或等待 `500ms` 后合并写入；活动文件单文件 `50MB` 自动轮转，活动文件与网关自己生成的归档合计默认最多 `200MB`。这些值分别由 `observability.logs.flush_byte_threshold`、`flush_max_delay_ms`、`max_file_bytes` 和 `retention_max_bytes` 配置。归档清理只在启动和轮转边界扫描目录，不会处理同前缀的用户备份文件。日志流故障会降级，不会以未处理异常中断代理；慢盘待写队列由 `observability.logs.queue_max_bytes` 配置，默认 `4MB`、允许 `64KB..64MB`，超出部分只继续输出到当前控制台，不阻塞普通代理。批量阈值会自动收敛到不超过队列、单文件和总保留上限。
- 管理页实时状态、请求列表、拦截错误和日志保持约 `2s` 刷新；历史 reasoning 与历史导入约 `30s` 刷新，页面隐藏时暂停，避免日期范围历史文件被实时轮询反复读取。
- 严格流式拦截会缓存 SSE，请求体也会先读入内存；高并发或大响应场景需要额外压测、日志轮转和内存上限治理。

## 本地验证

`scripts/test-gateway-e2e.mjs` 可通过 `SQLITE3_EXE` 指定创建 SQLite 测试夹具时使用的 CLI，但 gateway 子进程仍按命令名 `sqlite3` 从 PATH 查找运行时依赖。因此，完整历史导入 E2E 仍要求 PATH 中可用的 `sqlite3`。测试入口都应使用临时目录和动态端口；仍按下面顺序串行运行，不要同时运行 `.ps1` 包装和其对应 `.mjs`。

直接运行 Node 测试入口：

```powershell
node .\test\test-provider-pool-scheduler.mjs
node .\test\test-provider-pool-hot-reload-runtime.mjs
node .\test\test-provider-pool-health.mjs
node .\test\test-provider-pool-affinity-runtime.mjs
node .\test\test-provider-pool-config-security.mjs
node .\test\test-provider-pool-model-routing.mjs
node .\test\test-provider-pool-health-gateway.mjs
node .\test\test-provider-pool-hot-reload-gateway.mjs
node .\test\test-provider-pool-leases-lifecycle.mjs
node .\test\test-responses-provider-affinity.mjs
node .\test\test-provider-pool-management-ui.mjs
node .\test\test-root-gateway-control.mjs
node .\test\test-request-links.mjs
node .\test\test-request-concurrency-queue.mjs
node .\test\test-observability-persistence.mjs
node .\test\test-observability-management-ui.mjs
node .\test\test-request-error-persistence.mjs
node .\test\test-upstream-error-policy.mjs
node .\test\test-pre-dispatch-client-disconnect.mjs
node .\scripts\test-gateway-e2e.mjs
node .\scripts\test-install-restore.mjs
node .\scripts\test-launch-ui.mjs
node .\scripts\test-launch-ui-unix.mjs
node --check .\gateway.mjs
node --check .\provider-pool-runtime.mjs
node --check .\provider-pool-health.mjs
node --check .\provider-pool-affinity.mjs
node --check .\scripts\admin-lib.mjs
node --check .\test\test-provider-pool-config-security.mjs
node --check .\test\test-provider-pool-scheduler.mjs
node --check .\test\test-provider-pool-hot-reload-runtime.mjs
node --check .\test\test-provider-pool-health.mjs
node --check .\test\test-provider-pool-affinity-runtime.mjs
node --check .\test\test-provider-pool-model-routing.mjs
node --check .\test\test-provider-pool-health-gateway.mjs
node --check .\test\test-provider-pool-hot-reload-gateway.mjs
node --check .\test\test-provider-pool-leases-lifecycle.mjs
node --check .\test\test-responses-provider-affinity.mjs
node --check .\test\test-provider-pool-management-ui.mjs
node --check .\test\test-root-gateway-control.mjs
node --check .\test\test-request-links.mjs
node --check .\test\test-request-concurrency-queue.mjs
node --check .\test\test-observability-persistence.mjs
node --check .\test\test-observability-management-ui.mjs
node --check .\test\test-request-error-persistence.mjs
node --check .\test\test-upstream-error-policy.mjs
node --check .\test\test-pre-dispatch-client-disconnect.mjs
node --check .\scripts\test-gateway-e2e.mjs
node --check .\scripts\test-install-restore.mjs
node --check .\scripts\test-launch-ui.mjs
node --check .\scripts\test-launch-ui-unix.mjs
Get-Content -Raw -Encoding UTF8 .\config.example.json | ConvertFrom-Json | Out-Null
git diff --check
```

显式模型供应商路由的定向门禁必须按下面顺序串行执行；最后一项涉及进程生命周期，不能与其它 gateway 测试并行：

```powershell
node .\test\test-provider-pool-config-security.mjs
node .\test\test-provider-pool-scheduler.mjs
node .\test\test-provider-pool-model-routing.mjs
node .\test\test-provider-pool-hot-reload-runtime.mjs
node .\test\test-provider-pool-hot-reload-gateway.mjs
node .\test\test-responses-provider-affinity.mjs
node .\test\test-provider-pool-leases-lifecycle.mjs
```

直接覆盖说明：

- `test-provider-pool-scheduler.mjs` 锁定 fallback discovery 的可调度 preferred/fallback/remainder 顺序、`binding_hit|discovery_constraint|null` 内部 provenance、discovery constraint 对真实 SWRR active set/credit 的零修改、每次 wake 的 tier/account 重算、health reserve 同步重入后的 selection revision 重选与 probe token 释放，以及 `128x256` discovery 和 Provider-local reservation 索引边界。
- `test-responses-provider-affinity.mjs` 使用隔离 gateway 锁定同一 runtime 的 A preferred/B fallback 与 A1/A2 shared-scope waiter 重选、fallback preferred 多状态域先行、B 零误派发、request-link/status 与实际 lease 一致，以及每个 attempt 的 `previous_response_id` UTF-8 字节保持。
- `test-provider-pool-hot-reload-runtime.mjs`、`test-provider-pool-hot-reload-gateway.mjs` 继续覆盖 runtime replacement 与旧 lease；它们不能替代上面的 same-runtime wake 回归。`test-provider-pool-affinity-runtime.mjs` 继续覆盖进程内 binding 原子性和零持久化边界。

以上是直接回归入口和覆盖合同，不等于本轮已经执行或通过所有 broad tests。每次交付都必须按实际运行结果逐项记录 PASS/FAIL/BLOCKED；不得用历史 PASS、源码审查或局部命令替代本轮证据。

这些 E2E 会创建和清理临时 gateway、PID 文件与健康端口，必须按上面顺序串行执行，不要并行运行 `test-launch-ui.mjs` 与其它进程生命周期测试。四个 provider-pool 纯状态测试先运行且不启动进程；其余 provider-pool gateway/UI tests 全部使用临时 raw config/state、A/B/C 假上游和动态非 `4610` 端口，并在 `finally` 中清理。`test-provider-pool-model-routing.mjs` 还覆盖 HTTP 401、结构化 auth/model/capacity、HTTP 200 SSE 中可归类的结构化 failure 和写前 `terminated` 的即时切换，断言旧 policy/guard budget 不增加，并覆盖写出 progress 后零重放。`test-provider-pool-leases-lifecycle.mjs` 使用临时 Node preload 延迟 source `reader.cancel()`，同时覆盖 affinity bypass 在第二次 source `read()` 抛出 `TypeError("terminated")` 的异常路径，断言底层 cleanup gate 放行前后继真实 fetch 不能越过 physical cap。`test-root-gateway-control.mjs` 专门覆盖根目录 `start.cmd/stop.cmd -> one-click-gateway.ps1` 控制链，使用临时 Codex 配置、临时状态目录、假上游和动态端口，并明确拒绝 `4610`；同时校验 PowerShell 5.1 回退、上游透传、state 丢失后的原 PID 复用、state/PID 同时丢失后的 runtime PID 恢复、错误 live PID 与错误备份拒绝、精确恢复来源、配置恢复以及 PID/state/端口清理。`test-upstream-error-policy.mjs` 使用独立假上游验证任意非 Capacity 502/503、其它 4xx/5xx、根层与嵌套 `error.message`、SSE `response.failed`/`event:error`、Capacity/429 优先级、六组独立预算、固定间隔、耗尽透传原正文、已写流式内容后禁止重放，以及 transport `fetch failed` 在策略关闭、1/2 次配置重试、耗尽、列表外路径、等待中断连和 deadline 无法容纳间隔时的真实 attempt/failed/metrics 契约；同时覆盖 request-link 终态、配置 API 部分更新、稀疏配置默认值、旧 502 动作重启保持、六组管理页开关/禁用联动/保存 payload/服务端回填/摘要行为和规则卡片可收缩 CSS 布局契约。测试默认使用动态空闲端口并拒绝 `4610`，同时校验 health 的 `process_id`。`test-install-restore.mjs` 还覆盖 Windows 旧策略迁移时超过 Int32 的安全整数预算。`test-launch-ui.mjs` 的成功复用迁移额外放入 24 层 top-level future config sentinel，断言 PowerShell raw clone、canonical compare 与写回不会截断未知字段。`test-pre-dispatch-client-disconnect.mjs` 通过临时 preload 只延迟一次本地 `state.json` 读取，验证客户端在真实 fetch 前断开时，上游请求、代理总数、active、attempt 和 retry 均不增加，请求链接仍按 `client_disconnected` 收口。`test-request-links.mjs` 覆盖 preparing/running/completed/failed、Responses/Chat Completions 的 input、cached input/cache creation/reasoning/output/total Token、列表输入扣除缓存、缺失 Token 子字段省略、双 HTTP 标签与三表统一列顺序、请求表并发取同一 request-links 快照且不被 status attempt 指标覆盖、TPS、429 与 transport 配置化重试的逐 attempt 详情、429 重试恢复与耗尽透传失败状态、413 本地拒绝、详情 API、请求/响应正文的预览层不做通用字段级二次脱敏与 64 KiB 截断、截断字节计数、JSON/SSE `data:` 格式化、英文 Token/max 文案、页面展示全部已保留条目、不再发送 UI `limit`、100 条终态滚动上限、正在请求条目优先保留、同一快照 `active_count` 与中文 UI 结构；默认使用动态空闲端口，也可通过 `REQUEST_LINKS_TEST_PORT=4611` 固定到隔离端口，且会明确拒绝 `4610` 并校验 health 的 `process_id` 必须属于本次测试子进程。`test-request-concurrency-queue.mjs` 使用临时 config/state、假上游和动态非 `4610` 端口，覆盖默认 `true/15`、全局 FIFO、运行中 `2 -> 4 -> 1` 的升降上限、关闭后的即时 FIFO 排空与新请求直通、严格配置校验、默认 100 个 waiter 被接纳且第 101 个立即返回 `503 gateway_queue_full`、无 gateway queue timeout、`queue_offset` 分页、普通 bypass 路径受槽位、队列饱和时 health/status/config 管理面可用、HTTP 503 重试等待持续占用外层槽位、排队断开零 attempt/零 upstream，以及 restore 驱动的 shutdown 对 queued waiter 返回 `503 gateway_shutting_down`；它在 `finally` 中回收 gateway、假上游和临时目录。如果系统有多个 Node 版本，先用 `Get-Command node` 和 `node --version` 确认实际运行的是 Node.js 18+；不要把某台机器的 Codex runtime 绝对路径写进共享命令。

`test-gateway-e2e.mjs`、`test-install-restore.mjs`、`test-launch-ui.mjs` 与 `test-launch-ui-unix.mjs` 的动态端口分配器都显式重试 `4610`，因此即使操作系统把该端口分给 `listen(0)`，测试也会先释放再重新取号；不得删除这层保护。

`test-install-restore.mjs`、`test-launch-ui.mjs` 与 `test-launch-ui-unix.mjs` 共同覆盖同一 provider 下两个账号的 live rehydrate：全部 credential ops 在一次配置 POST 中提交，`config_revision` 精确增加一次，两个 raw Bearer key 均按 provider/account ID 保留；public status 对两个账号只返回 `credential_configured` 与脱敏预览，且不包含任一 raw secret。

`test-observability-persistence.mjs` 使用独立临时状态目录、假上游和动态端口，覆盖 lightweight 模式零观测快照、audit 模式按批量阈值落盘、管理 API 的严格观测配置保存、并发局部保存不丢字段、配置写入失败不替换 runtime、lightweight 下调内存上限即时裁剪，以及低于阈值时通过恢复关闭仍会刷出最后一批 analytics 和拦截错误；测试明确拒绝 `4610`，并在 `finally` 中回收隔离 gateway、假上游和临时文件。`test-observability-management-ui.mjs` 使用 Playwright 打开同样隔离的管理页，真实切换 audit、填写条数/MB/秒数、点击保存，并核对单位换算后的临时 `config.json`；它也明确拒绝 `4610` 并清理浏览器、gateway 和临时目录。`test-request-error-persistence.mjs` 使用独立临时状态目录、假上游和动态空闲端口，串行覆盖按 session 聚合、未知 session 隔离、真实 blocked attempt、恢复/失败终态、跨 gateway 重启、启动/写入/GET 的 7 天与 2000 条裁剪、未来 5 分钟容差、16 MiB 原始输入与 4000 条 records 载入门槛、受限的上游 JSON/SSE 错误预览（含超过 `64 KiB` 的流式前缀/总字节数/未脱敏边界）、敏感字段白名单、损坏/未知 schema 降级、持久化 I/O 故障隔离，以及 Node/PowerShell 普通 stop 在终止前等待最后 generation 落盘；测试明确拒绝 `4610`，并在 `finally` 中回收隔离 gateway、假上游和临时文件。

涉及 PowerShell 变更时继续执行 AST 解析：

```powershell
$files = rg --files -g '*.ps1'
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
