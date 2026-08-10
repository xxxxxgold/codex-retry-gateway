# Codex Retry Gateway

TG群：[https://t.me/AI_INPUT_IM](https://t.me/AI_INPUT_IM)

一个不依赖 `cc-switch` 路由模式的独立本地网关。

项目真源说明：

- 如果你想看“这个项目当前代码到底负责什么、请求链路怎么走、统计口径怎么算、主动/被动探针边界在哪里”，优先看：
  - `docs/superpowers/specs/2026-06-28-project-source-of-truth.md`
- 当前文档与历史计划的边界见 `docs/README.md`。

目标：

- 保持 Codex 继续使用现有 `auth.json`
- 只把 `config.toml` 的当前 provider `base_url` 改成本地网关
- reasoning 观测精确区分 `gpt-5.6-sol`、`gpt-5.6-terra`、`gpt-5.6-luna`，并接受 `minimal / low / medium / high / xhigh / max / ultra` 思考等级；三个 5.6 模型不会折叠成同一个统计键
- 非流式默认按 `518*n - 2` 公式匹配 `reasoning_tokens = 516 / 1034 / 1552 / 2070...`，命中后先在网关内部重试，超过上限后才返回 `502`
- 流式在 `reasoning_tokens` 主规则命中时默认使用 Responses 安全续写恢复；网关会把多次安全续写折叠成一个下游 SSE：命中轮 lifecycle / reasoning / final answer / message / tool call 均视为不可信并丢弃，最终只透出干净完成轮自带的 lifecycle 与输出；命中会继续安全续写，最多尝试 `guard_retry_attempts` 次，耗尽后仍命中才返回 `502`
- 拦截规则默认并推荐 `reasoning_tokens` 长度模式；`final_answer_only_high_xhigh` 仅作为实验收窄规则；续写恢复是流式命中动作，不是拦截规则本身
- `final_answer_only_high_xhigh` 排除普通 `reasoning_tokens=0`，这类样本只观察落盘；`reasoning_tokens=null/缺失` 或非 0 的 high/xhigh final answer only 仍可命中实验规则
- `stream_action=continuation_recovery` 是默认流式命中动作，不是单独的拦截规则。命中样本仍由 `intercept_rule_mode` 和 `reasoning_match_mode` 决定：默认公式模式匹配 `516、1034、1552、2070...` 这类所有 `518*n - 2` 值；仅当 `intercept_rule_mode=reasoning_tokens` 且 `/responses` 或 `/v1/responses` 的流式响应命中时尝试续写恢复，使用 `guard_retry_attempts=5` 控制最大内部尝试次数；`final_answer_only_high_xhigh` 实验规则即使选择该动作，也只共用 `guard_retry_attempts` 做普通内部重试/最终拦截；续写请求会删除 `previous_response_id`，只显式 replay 原始 input 并追加 `phase=commentary` 标记，默认不自动请求 `reasoning.encrypted_content`，续写 replay 会过滤原始 input 中的 reasoning item / `encrypted_content`，安全模式下即使原请求显式 include 且本轮未命中，也会在所有下游响应体和本地请求摘要中剥离 `encrypted_content`，包括 Capacity/429 的透传错误体；也不 replay 命中轮 encrypted reasoning item；每次命中都会继续安全续写，最多尝试 `guard_retry_attempts` 次；多次安全续写会折叠为一个 coherent downstream SSE，中间轮的 reasoning item / tentative final answer / message / tool call、`response.completed` 和 `[DONE]` 不会透给客户端；耗尽后仍命中才返回拦截状态
- 管理页运行状态会实时展示续写恢复效果：`续写次数` 记录本次启动以来触发 Responses 流式续写恢复的次数，`续写成功率` 按成功透传的客户端请求数 / 续写尝试次数计算，是偏保守的运行指标
- 只有显式 `context_compaction` 且 `reasoning_tokens=0` 的压缩响应可豁免拦截；`remote_compaction_v2` 仅是 beta feature 标记，普通 turn 的 516/1034/1552 仍按 `reasoning_tokens` 主规则命中并内部重试
- `intercept_rule_mode=none` 会关闭 reasoning 命中、拦截、续写恢复和专用 encrypted content 剥离，正常流式响应直接透传，但请求与每次上游尝试仍进入全量统计
- Capacity、HTTP 429、HTTP 502/503、其它 4xx、其它 5xx 和结构化 `error.message` 是独立于 reasoning 规则的六组可叠加策略；每组都有开关、重试次数和固定间隔，且使用自己的预算
- 响应超时保护默认关闭；启用后可分别约束首个有效输出与整个客户端请求的总耗时，首 progress 重试只与 reasoning、Responses 续写恢复共用 `guard_retry_attempts`
- 默认同时拦截 root 路径和 `/v1` 路径：
  - `/responses`
  - `/chat/completions`
  - `/v1/responses`
  - `/v1/chat/completions`

限制：

- 这个网关不负责 `Responses` 和 `Chat Completions` 协议互转
- 如果你的上游本身不支持 Codex 当前使用的协议，这个网关不会替你补齐转换能力
- 这个网关是本机单进程代理，适合 Codex 本地路由与少量并发请求；管理面没有认证、授权或 CSRF 防护，不支持公网或远程暴露

## 默认路径

Windows:

- Codex 配置：`%USERPROFILE%\.codex\config.toml`
- Gateway 状态目录：`%USERPROFILE%\.codex-retry-gateway`

macOS / Linux:

- Codex 配置：`~/.codex/config.toml`
- Gateway 状态目录：`~/.codex-retry-gateway`

## 当前版本说明

- 这是一个可独立发布、独立运行的仓库
- 默认监听地址是 `http://127.0.0.1:4610`
- 默认示例上游见 `config.example.json`
- 实际运行时配置会写到当前用户目录下的 gateway 状态目录

## 一键启动并打开管理页

在仓库根目录执行：

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1
```

macOS / Linux:

```bash
bash ./scripts/launch-ui.sh
```

这个脚本是默认入口，执行后会自动完成：

- 第一次运行时：
  - 备份当前用户目录下的 Codex `config.toml`
  - 生成当前用户目录下的 gateway `config.json`
  - 启动本地 gateway
  - 把当前 `model_provider` 对应的 `base_url` 改到本地 gateway
- 之后再次运行时：
  - 自动复用现有安装状态
  - 同时核对 provider、gateway 配置、PID 与 health；配置和健康状态都正确时不改文件、不重启进程
  - provider 被外部工具改走时只恢复 gateway 接管，不改现有 upstream、不重启健康 gateway
  - provider 指向真实上游且恢复备份缺失时，先保存一次当前真实 provider 配置；切换 provider 时为新 provider 建立独立恢复点，不复用旧 provider 备份；provider 已指向 gateway 时不会把 gateway 配置伪装成恢复点
  - PID 只有在 health 返回的 `process_id` 与 PID 文件一致时才视为受管 gateway；陈旧 PID 即使碰巧指向存活进程，也只清理 PID 文件，不终止无关进程
  - 手工 install 与一键 launch 共用同一套接管恢复控制面；直接 start 即使未指定 restart，也会先验证 PID 身份
  - gateway 停止或 PID 对应实例不健康时才重新拉起；配置需要迁移时才重启加载新配置
  - `config.json` 丢失但旧 gateway 仍健康时，从已验证进程的状态接口恢复运行时配置；迁移失败会恢复文件原始存在性和旧健康实例
  - stop/restore 在 `config.json` 丢失时会通过 state 地址重新绑定 PID；空、死亡或无效 PID 会清理，只有“PID 仍存活但无法证明属于 gateway”时才保留 PID/state 并拒绝误杀
  - 新进程只有在 health 返回自己的 `process_id` 时才算启动成功；其它进程返回 HTTP 200 也不会误判
  - 新 child 从 PID 写入开始就进入 start 的清理事务；PID 写入、存活检查或 health 验证失败时直接终止，并且只有确认退出后才删除仍属于该 child 的 PID 文件，不依赖上层 stop 补救
  - 恢复 Codex 原设置前会确认备份路径是普通文件，目录或失效路径不会先停止 gateway
  - 配置迁移启动失败时恢复修改前文件；迁移前实例健康时会按旧配置重新拉起
  - 自动再次打开管理页

默认会打开：

```text
http://127.0.0.1:4610/__codex_retry_gateway/ui
```

如果你只想启动、不自动开浏览器：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1 -NoOpen
```

```bash
bash ./scripts/launch-ui.sh --no-open
```

常用参数：

- Windows 参数：
  - `-CodexConfigPath`
  - `-StateRoot`
  - `-ListenHost`
  - `-ListenPort`
  - `-NoOpen`
- macOS / Linux 参数：
  - `--codex-config-path`
  - `--state-root`
  - `--listen-host`
  - `--listen-port`
  - `--no-open`

其它生命周期入口使用各自参数，不要把 launch 参数表直接套用：

| 动作 | Windows | macOS / Linux |
|---|---|---|
| start | `-ConfigPath -LogPath -StateRoot -RestartIfRunning` | `--config-path --log-path --state-root --restart-if-running` |
| stop | `-StateRoot -Quiet` | `--state-root --quiet` |
| restore | `-CodexConfigPath -StateRoot` | `--codex-config-path --state-root` |

自定义 Codex 配置路径或状态目录安装后，脚本级 restore 必须传回同一组路径；它不会自动用 `state.json` 中的路径覆盖调用参数。UI restore 则使用当前 state 记录的路径。

macOS / Linux 说明：

- 需要 `bash`
- 需要 `Node.js 18+`
- Unix 入口会调用跨平台 `node` 管理核心，不依赖 PowerShell
- 推荐显式使用 `bash ...sh`
- 这样即使目录是从 Windows 或压缩包复制过来、没有可执行位，也能直接运行

## 手工安装入口

如果你明确只想做脚本级安装，不想自动打开 UI，也可以直接执行：

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install-for-current-provider.ps1
```

macOS / Linux:

```bash
bash ./scripts/install-for-current-provider.sh
```

## 如何恢复

Windows:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\restore-codex-config.ps1
```

macOS / Linux:

```bash
bash ./scripts/restore-codex-config.sh
```

这个脚本会：

- 停掉本地 gateway
- 用最近一次备份恢复当前用户目录下的 Codex `config.toml`
- 删除当前安装状态文件
- 如果 state 没有指向真实存在的备份文件，脚本会明确失败；不会用已经指向 gateway 的配置伪造恢复点

## 管理页面

页面入口：

```text
http://127.0.0.1:4610/__codex_retry_gateway/ui
```

> **安全边界**：管理页以及 status、logs、request-links、config、analytics、probe、import/export、restore API 当前都没有认证、授权、Origin/CSRF 校验或 CSP。只允许在可信单用户环境监听 loopback；不要使用 `0.0.0.0` / `::`、端口映射、反向代理、隧道或远程转发暴露。状态接口会返回真实 upstream 和本机绝对路径，请求详情还会返回有界但未脱敏的请求/响应正文预览，因此管理面整体必须按敏感数据处理。当前两个模型/探针表格还有未修复的动态 `innerHTML` 注入风险，详见项目真源和 `err.md`。

页面里可以直接做这几件事：

- 打开顶部 `TG群：https://t.me/AI_INPUT_IM` 入口
- 看当前监听地址、真实上游、当前 provider、当前 Codex base URL
- 看本次 gateway 启动以来的实时统计
  - 代理请求总数
  - 被检查响应总数
  - 当前规则命中总数
  - 实际拦截总数
  - 实际拦截占比
  - 流式 / 非流式规则命中次数
  - 流式 / 非流式实际拦截次数
  - 续写次数
  - 续写成功率
- 看模型家族一致性统计
  - 本地请求模型占比
  - 上游声明模型占比
  - 流式声明模型占比
  - 声明一致率
  - `gpt-5.4`、`gpt-5.5`、`gpt-5.6-sol`、`gpt-5.6-terra`、`gpt-5.6-luna` 分别统计，不折叠 5.6 变体
  - `400K` 家族异常次数
  - 单请求模型漂移次数
  - 疑似请求内重建/重试次数
- 看主动探针统计
  - 最近目标模型
  - 通过次数
  - warning 次数
  - 违约次数
  - transport error 次数
  - 最近主动探针样本与日志证据
- 看历史导入分析
  - 先做字段预检，展示 `analysis_value`、`conclusion` 和 `field_coverage`
  - 缺少核心 reasoning 行为字段时标记 `no_analysis_value`，不把纯历史聚合误当成特征证据
  - SQLite 数据源依赖 PATH 中可直接执行的 `sqlite3` CLI；`SQLITE3_EXE` 只用于 E2E 创建测试夹具，不会改变 gateway 运行时调用的可执行文件
  - 后台聚合 CC Switch SQLite 历史请求
  - 后台聚合 Codex SQLite 日志关键词、等级和 target
  - 文件级索引 Codex session JSONL 大文件
  - 展示导入进度、数据源、请求量、token、延迟、日志行数和 session 体积
- 改 `reasoning_equals`
- 改 `reasoning_match_mode`：手动填写 `reasoning_equals`，或使用完整 `518*n - 2` 公式
- 改拦截规则模式：推荐 `reasoning_tokens`；`final_answer_only_high_xhigh` 仅用于短时实验和候选特征复盘；`none` 不使用 reasoning 规则并直接透传
- 改流式 / 非流式拦截目标
- 改 `stream_action`：标准保护、Responses 流式续写恢复、或兼容旧行为断开连接
- 改 `endpoints`
- 改 `non_stream_status_code`
- 改 `guard_retry_attempts`
- 分别设置 Capacity、HTTP 429、HTTP 502/503 上游不可用、其它 4xx、其它 5xx 和结构化 `error.message` 的启用开关、最大重试次数和固定间隔
- 独立开启响应超时保护，并设置首个有效输出阈值、总耗时阈值和首 progress 超时动作
- 开关 `log_match`
- 动态查看进程内最多 100 条代理请求，并按“正在请求 / 成功 / 失败”分表展示生命周期、拦截结果、HTTP、attempt/retry、input/cached input/cache creation/reasoning/output/total Token、输出 TPS 与耗时。正在请求的条目在滚动淘汰和 `1-100` 显示条数内优先保留；只有最终客户端 HTTP 2xx/3xx 记为成功，透传 429/5xx 仍记为失败。标题旁的“当前并发”与三表使用同一次 request-links 快照，表示当前 active 外层请求数；status 中按上游 attempt 维护的 active 指标只保留在运行统计说明中，不覆盖请求表。点击请求可查看最近 25 次 attempt，以及客户端原始请求和最终实际返回内容的进程内预览。管理 API 保留上游总输入口径；列表与详情的“输入”显示为总输入扣除缓存输入后的非缓存输入，缓存输入和缓存创建分别显示，列表中缺失的 Token 子字段不会输出占位段。每侧正文最多保留 `64 KiB`，详情会格式化普通 JSON 与 SSE `data:` 中的 JSON；正文不做字段脱敏，超长或二进制内容会明确标记。链接会移除 userinfo/hash，并把常见敏感查询参数值替换为 `REDACTED`
- 动态查看当前 gateway 的实时日志
- 一键恢复 Codex 原设置

Issue #9 收口说明：

- 已增加 reasoning 行为统计大盘，包含 `reasoning_tokens` 高频排行，用于识别高频 reason token 作为候选特征值。
- 高频排行不是自动定性结论，只作为候选观察入口；后续判断仍应结合模型家族、`reasoning.effort`、final answer only、commentary observed、耗时 / TPS / token 规模归一化偏差一起看。
- 已补上下文压缩保护：只有显式 `context_compaction` 且 `reasoning_tokens=0` 的响应只观察和落盘；`null` 或其它 token 值仍按当前拦截规则处理。
- PR 合并后可关闭 GitHub Issue #9：`https://github.com/nonononull/codex-retry-gateway/issues/9`。

Issue #11 收口说明：

- 历史版本增加了 `retry_upstream_capacity_errors` 布尔开关；该字段现在只保留为旧配置兼容入口。
- 新配置以 `capacity_retry` 和 `http_429_retry` 对象为真源；旧 `capacity_error_action`、`http_429_action` 及 Capacity 布尔字段仅保留给旧配置/API 兼容，并从新管理页隐藏。
- 六组策略的预算互相独立；除 Capacity 默认开启外，其余分类默认关闭，只有显式开启后才会重试。
- PR 合并后可关闭 GitHub Issue #11：`https://github.com/nonononull/codex-retry-gateway/issues/11`。

Issue #26 收口说明：

- `intercept_rule_mode=none` 只关闭 reasoning 规则，Capacity、HTTP 429、响应超时与全量采集仍可独立叠加；未启用首 progress 控制时，流式响应边读边透传。
- reasoning、Responses 续写恢复和首 progress 超时继续共用 `guard_retry_attempts`；六组错误策略各自使用 `max_retries`，彼此独立且不扣减 guard 预算。同一次上游响应只由优先级最高的策略接管一次。
- 每次真实上游 attempt 都落独立样本；首次 total 与 current 首 progress 都以真实 fetch 的 `upstream_fetch_started_at_ms` 为锚点，未派发候选不会伪装成 inspected sample。上传阶段客户端断连、错误策略固定等待中断连、总超时、已透传后断连和 observe-only 命中会按最终事实收口，不伪装成 413、重复失败或丢失规则命中事实。非流式 observe-only 会在实际写头/写 body 后再冻结样本，客户端首写与 forwarding 字段不会保持空值；模型洞察每个 attempt 只提交一次。
- 合法配置比较忽略对象成员顺序但保留数组值和顺序，Windows/Unix 复用启动不会因 `latency_guard` 等对象仅换序而重写配置或重启健康 gateway，也不会把 `endpoints`、`reasoning_equals` 这类字符串/数字/布尔数组错误归一化为对象。
- 本次可叠加策略由 GitHub Issue #26 跟踪：`https://github.com/nonononull/codex-retry-gateway/issues/26`。

说明：

- 页面保存配置后会立即热生效，不需要重启 gateway
- 页面点“恢复 Codex 原设置并关闭网关”后，当前页面会失联，这是预期行为
- 日常恢复优先用 UI；`restore-codex-config.ps1` 作为脚本级应急回滚入口保留
- UI 恢复不会再额外拉起恢复子进程，而是由当前 gateway 直接完成恢复并退出
- 统计口径默认按“本次 gateway 启动以来”累计
- 当前规则命中总数表示命中当前拦截规则的次数，不等于实际拦截次数；默认规则模式是 `reasoning_tokens`，命中值默认来自完整 `518*n - 2` 公式，也可切回手动 `reasoning_equals`；切到 `final_answer_only_high_xhigh` 后则按 high/xhigh 的 final answer only 结构计数并排除普通 `reasoning_tokens=0`；`none` 不产生 reasoning 规则命中，但仍完整采集；`stream_action=continuation_recovery` 只改变流式命中后的处理动作，不改变规则命中口径
- 实际拦截占比 = 实际拦截总数 / 被检查响应总数
- 关闭某一类拦截后，该类命中仍会继续计入规则命中与模型一致性观测，但不会计入实际拦截
- `guard_retry_attempts` 是 reasoning 普通重试、Responses 续写恢复和首个有效输出超时的共享内部追加尝试预算；六组错误策略不消耗该预算
- 运行状态里的“续写次数”表示本次 gateway 启动以来实际触发 Responses 流式续写恢复的次数；“续写成功率”表示成功透传的客户端请求数 / 续写尝试次数
- 续写恢复命中后，命中轮会计入实际拦截；网关丢弃中间命中轮 lifecycle、reasoning item、tentative final answer、message、tool call、`response.completed` 与 `[DONE]`，最终只保留干净完成轮自带的 `response.created` / `response.in_progress` / `response.completed` / `[DONE]`；后续轮再次命中会继续安全续写，直到 `guard_retry_attempts` 耗尽；只有最终成功透传给客户端时，才计入续写成功，耗尽后仍命中则返回 `502`
- 分类优先级固定为 Capacity -> HTTP 429 -> HTTP 502/503 上游不可用 -> 其它 4xx -> 其它 5xx -> 结构化 `error.message`。Capacity 识别容量文案及 `server_is_overloaded`、`slow_down`、`server_overloaded` 等结构化信号；非 Capacity 的 502/503 只按状态码归入上游不可用，不再要求固定英文正文。
- `error.message` 兜底只读取 `payload.error.message`、`payload.response.error.message`，以及 SSE `response.failed`、`event:error`、兼容 `task_complete` 事件中的相同结构；不会用任意正文子串触发。
- 六组错误策略统一使用各自配置的 `interval_ms` 固定等待。等待中总 deadline 到期时 timeout 优先，不会重复落样本或创建新 attempt；客户端断开时不派发下一次请求。真实 fetch 启动后才增加对应分类预算、代理总数和 active。
- `inspected_response_count` 按已取得上游响应的 attempt 计数；等待重试时客户端断连不会再同时增加 `failed_proxy_request_count`，总 timeout 也会进入 inspected 分母，使 `total = inspected + bypassed + failed + active` 保持可核对
- `endpoints` 是 reasoning、六组错误策略和 latency guard 的共同管理边界；未列入的路径完全旁路这些策略。
- `latency_guard.first_progress_timeout_ms` 与 `latency_guard.total_timeout_ms` 只接受 `0..2_147_483_647` 的整数；`0` 表示单独关闭该阈值，避免超过 Node 定时器上限后被缩短成近似立即超时
- 首 progress 与总 deadline 都按绝对墙钟执行，timer 只负责唤醒；非流式 JSON/脱敏、流式 SSE 解析与结构遍历、每个 chunk、EOF、reader 异常、retry 派发和客户端写入前都会复核。每个流式 chunk 会先处理检查上限，再按 total、first-progress 的顺序复核；前序 lifecycle 可以在 deadline 前到达，首个跨线 lifecycle 会立即超时，事件循环阻塞或迟到 timer 不能把 200 写出后再补救
- 流式 `text/plain` 或其它非 SSE 响应的首个非空 chunk 也算首 progress；误标 Content-Type 时使用有界待判状态识别 `data:` / `event:` / `id:` / `retry:` / comment，字段名和 JSON 都可跨 chunk，解析出 JSON data 后确认为 SSE；完整不可识别事件会在本 chunk 明确回退普通文本，即使尾部又留下候选前缀也不重新压住 progress；独立 UTF-8 BOM 即使三个 UTF-8 字节跨网络 chunk 也不算 progress，BOM 后的候选超限仍 fail-closed；支持 LF、CR、CRLF 及混合空行，EOF 会 flush 纯 CR 完整终态事件
- `stream_action=disconnect` 在 chunk 阶段或 EOF 最终结构判定才命中 reasoning/final-answer-only 时都会实际断连并记录 `final_action=disconnect`，不会因为响应已写出而降成 observe-only
- SSE 事件解析状态固定受 `1MiB` 字节硬上限约束；即使误标流的首个事件就是超大 `response.completed`，也会先按检查失败 fail-closed，不会先误算 progress 或转入 timeout。`none` 或 observe-only 场景继续原样透传并在样本中记录检查失败；reasoning 流式保护无法检查超大 SSE 事件时，尚未写响应则返回 `502 response_inspection_limit_exceeded`，已写响应则取消上游、断开下游并记录 `response_inspection_limit_disconnected_after_forward`，不会静默绕过 516/续写规则
- 一旦响应头或不可撤回内容已经写给客户端，gateway 就不能把状态改成 502，也不能重新派发并拼接第二轮输出；后续总超时只能取消上游并断开连接，样本记录 `timeout_disconnected_after_forward`
- 网关内部重试的每次上游尝试都会计入代理请求总数；每次拿到并检查的响应都会计入被检查响应总数；命中当前拦截规则会计入当前规则命中总数，被吞掉重试或最终拦截会计入实际拦截总数
- 命中日志里的 `action=internal_retry remaining=N` 表示本次命中只在网关内部吞掉并继续重试，没有把失败状态返回给 Codex；`action=return_status_502` 才表示已经达到重试上限或配置为 `0`，本次会对 Codex 返回拦截状态
- `context_compaction` 样本会保留在大盘和导出里；只有实际豁免的 `reasoning_tokens=0` 样本会写入 `intercept_exempt_reason=context_compaction`，其它值仍会计入当前规则命中和实际拦截
- 模型家族一致性面板里的“上游模型”是上游自报
- “声明一致”不等于已证明真实运行一致
- “400K 家族异常”只表示行为上疑似不符合 `1M` 家族
- “单请求模型漂移”和“疑似请求内重建/重试”都按高风险展示
- “疑似请求内重建/重试”仅基于响应信号推断，不能直接确认缓存重建
- 主动探针默认关闭，并且与普通代理请求统计完全隔离
- 主动探针当前只做“声明契约证伪”，不做真实底层模型归因
- 主动探针目标可以分别选择 `gpt-5.4`、`gpt-5.5`、`gpt-5.6-sol`、`gpt-5.6-terra`、`gpt-5.6-luna`；5.6 三个变体分别采集和展示
- 主动探针继承最近真实请求的 effort 时会按目标模型能力约束：5.4/5.5 为 `low..xhigh`，5.6 sol/terra 为 `low..ultra`，5.6 luna 为 `low..max`；这只影响主动探针出站请求，不裁剪普通请求的采集值
- 长上下文与 `gpt-5.5` 图片输入属于硬契约探针，可产出 `violation`
- 响应结构、身份一致性、训练截止日期 / 知识表现属于辅助探针，默认只产出 `warning`

## reasoning 行为统计后续路线

代码层已经完成第一阶段：全量采集、按日落盘、时间段大盘、JSON / CSV 导出、候选特征组合展示。
同时已补历史导入分析第一版：它独立于实时 reasoning analytics，只做后台聚合摘要，不把本地大库完整灌入实时日文件。

运行态注意：

- 如果本机 `127.0.0.1:4610` 还是旧 gateway 进程，新接口不会自动生效。
- 重新拉起或重启 gateway 后，才会开始写入 `%USERPROFILE%\.codex-retry-gateway\analytics\reasoning-behavior-YYYY-MM-DD.json`。
- 验证 `GET /__codex_retry_gateway/api/analytics/reasoning` 应返回 JSON；如果返回上游 HTML，说明当前运行实例没有加载 analytics 代码。
- 未经确认不要直接动正在承载 Codex 会话的路由进程。

后续不要把当前 `516` 全拦策略直接当成最终结论。`516` 只是高价值观察点，不等于“已确认降智”。真正要继续收敛的是这组组合特征：

```text
reasoning_tokens 异常值 + final_answer only + commentary_not_observed + 时序归一化偏差
```

海量数据分析口径：

- `gateway analytics` 是后续逐请求、逐重试、逐拦截的主事实源。
- `CC Switch` 日志和 `Codex session` 历史日志只做历史回填、字段探索和交叉校验。
- 实时特征分析通过 `/__codex_retry_gateway/api/analytics/reasoning/analyze` 读取 runtime analytics，并按统一 Profile `516_candidate_review_v1` 返回 `analysis_value`、`conclusion`、`field_coverage`、候选摘要和基线对比。
- 历史导入分析通过 `/__codex_retry_gateway/api/analytics/imports/run` 创建后台任务，通过 `/jobs/<job_id>` 轮询进度，通过 `/latest` 读取最近结果，通过 `/analyze` 对指定或最近 job 输出同口径分析结果。
- 历史导入第一版只聚合 CC Switch SQLite、Codex logs SQLite 和 Codex sessions JSONL 文件级索引；不会读取完整 prompt、完整 answer、Authorization 或 Cookie。
- 历史导入先跑 preflight；没有 `reasoning_tokens`、`final_answer_only`、`commentary_observed` 等核心字段时，结果为 `no_analysis_value`，可以保留摘要但不进入候选特征确认。
- 大盘优先看 rollup 聚合，明细只在时间段、模型、思考等级或候选特征下钻时读取。
- 面对 20GB 级 Codex session 历史日志，不做单进程全量 JSON 深解析；先用 `rg` / SQLite schema / key 扫描定位字段，再抽代表文件深解析。
- 导出默认按时间段输出 JSON / CSV；数据继续变大后必须走 rollup 优先、分页/分片、压缩包和每日索引，不让 UI 无边界深解析。
- 同步导出建议限制在 `31` 天以内；超过后创建后台导出任务，页面显示进度条和提醒，完成后再提供下载链接。
- 请求预览、失败摘要、响应摘要都必须截断和脱敏；CSV 默认只放结构字段、数值字段和状态字段。

516 分析口径：

- `普通观察 516`：命中 `reasoning_tokens=516`，但未同时满足候选复盘组合。
- `候选复盘 516`：`reasoning_tokens=516 + final_answer only + commentary_not_observed + 时序归一化偏差高`。
- `普通观察 516` 不等于确认正常，`候选复盘 516` 也不等于确认降智；两者都只是不同优先级的观察队列。
- UI 必须标注“516 只是观察点，不代表降智结论”，候选组合只能显示为“仅观察 / 候选复盘”。

后续优先级：

1. 继续扩充观测大盘，不改现有路由和拦截语义。
   - 补“普通观察 516 / 候选复盘 516”对比视图。
   - 补按 `gpt-5.4` / `gpt-5.5` / `gpt-5.6-sol` / `gpt-5.6-terra` / `gpt-5.6-luna`、`reasoning.effort`、token 规模分层后的时序对比。
   - 补时序归一化偏差分布图，不把耗时、TPS、token 长度拆成单独判据。
2. 优化时序归一化算法。
   - 当前 `time_normalization_deviation` 只是第一版固定 baseline。
   - 后续应按模型家族、思考等级、输入/输出 token 规模建立动态基线。
   - 网络延迟、上游排队、首 token 延迟要单独保留，不要混成一个“耗时短”结论。
3. 增强导出与离线分析。
   - CSV 可以继续扩列，补更完整的流式时序、结构计数、模型声明、重试链路字段。
   - 后台导出任务已经支持按日期慢慢导出；后续再补每日 rollup、明细索引和压缩包导出，不急着引入数据库。
4. 做 observe-only 特征规则。
   - 先只标记候选，不进入拦截。
   - 规则形态可以从 `reasoning_tokens_outlier + final_answer_only + commentary_not_observed + time_normalization_deviation` 开始。
   - UI 要明确显示“仅观察”，避免误以为已经自动拦截。
5. 人工确认后再做特征拦截。
   - 只有当样本足够、误伤可解释、普通观察 516 和候选复盘 516 能稳定区分后，才考虑把 observe-only 规则升级为 intercept。
   - 现有 `reasoning_equals` 自定义拦截仍保留；`final_answer_only_high_xhigh` 作为可切换新模式，效果不好可以直接回退默认模式。

暂时不做：

- 不做自动“降智”判定。
- 不用单个 `reasoning_tokens` 值直接定性。
- 不用单独耗时阈值拦截。
- 不保存完整 prompt、完整 answer 或 Authorization。
- 不把主动探针样本混进真实代理请求统计。

## 如何调整拦截条件

编辑：

```text
Windows: %USERPROFILE%\.codex-retry-gateway\config\config.json
macOS / Linux: ~/.codex-retry-gateway/config/config.json
```

常用字段：

- `reasoning_equals`
  - 默认 `[516, 1034, 1552]`
  - 仅在 `reasoning_match_mode=manual` 时作为命中列表；公式模式下只保留为回退/参考列表
- `reasoning_match_mode`
  - 默认 `formula_518n_minus_2`
  - `manual`：手动填写 `reasoning_equals`
  - `formula_518n_minus_2`：按公式匹配 `reasoning_tokens >= 516 && (reasoning_tokens + 2) % 518 === 0`，会覆盖 `516、1034、1552、2070...`，不是只匹配默认前三个值
- `intercept_rule_mode`
  - 默认并推荐 `reasoning_tokens`
  - `reasoning_tokens`：稳定主规则；具体命中由 `reasoning_match_mode` 决定，`manual` 使用 `reasoning_equals`，默认 `formula_518n_minus_2` 使用完整公式
  - `final_answer_only_high_xhigh`：实验收窄规则，仅当 `reasoning.effort` 为 `high` / `xhigh`，响应结构是 `final answer only`、未观察到 commentary、无 tool call、无 reasoning item，且 `reasoning_tokens` 为 `null/缺失` 或非 0 时命中；普通 `reasoning_tokens=0` 只观察落盘，不触发该实验规则
  - `none`：不使用 reasoning 规则；不拦截、不续写、不做续写专用 encrypted content 剥离，正常流式响应直接透传，但继续全量采集并可叠加 Capacity、429 与超时保护
  - `max` / `ultra` 会完整进入采集、导出和分析分桶，但不会被名称为 `final_answer_only_high_xhigh` 的实验规则扩大匹配
  - 三个模式三选一；效果不确定或以任务正确性优先时，使用 `reasoning_tokens`
  - `request_kind=context_compaction` 只有在 `reasoning_tokens=0` 时豁免；`516/1034/1552` 等命中值仍按当前规则处理，并受 `guard_retry_attempts` 控制
- `continuation_marker_text`
  - 默认 `Continue thinking...`
  - `stream_action=continuation_recovery` 续写请求追加的 `phase=commentary` 标记文本
  - 当前管理页不单独提供输入框；可通过配置文件或配置 API 保存
- `intercept_streaming`
  - 默认 `true`
  - 控制流式响应命中当前拦截规则后是否真正拦截
- `intercept_non_streaming`
  - 默认 `true`
  - 控制非流式响应命中当前拦截规则后是否真正拦截
  - 使用 `reasoning_tokens` 或 `final_answer_only_high_xhigh` 时，`intercept_streaming` 与 `intercept_non_streaming` 不能同时为 `false`；`none` 模式允许二者同时关闭并在复用启动时原样保留
- `endpoints`
  - 默认包含 root 与 `/v1` 两套路径
- `non_stream_status_code`
  - 默认 `502`
- `guard_retry_attempts`
  - 默认 `5`
  - 表示 reasoning、Responses 续写恢复和首 progress 超时允许的共享内部追加尝试次数
  - 值为 `N` 时，首个上游 attempt 之外最多再派发 `N` 次，因此极端情况下最多有 `N+1` 个共享预算 attempt；每次真实 `fetch` 都单独形成可见 attempt，不存在 attempt 内隐藏 transport 补偿
  - 六组错误策略各自使用自己的 `max_retries`，不消耗这里
  - `0` 表示不做内部尝试，直接按最终动作处理
  - 必须是大于等于 `0` 的普通十进制整数，管理页保存后立即生效；作为旧错误策略的迁移预算时还必须位于 JavaScript 安全整数范围
- `capacity_retry` / `http_429_retry` / `upstream_unavailable_retry` / `http_4xx_retry` / `http_5xx_retry` / `error_message_retry`
  - Capacity 默认 `{ "enabled": true, "max_retries": 5, "interval_ms": 1000 }`；其余五组默认 `{ "enabled": false, "max_retries": 3, "interval_ms": 1000 }`
  - 分类顺序固定为 Capacity、HTTP 429、HTTP 502/503、其它 4xx、其它 5xx、结构化 `error.message`；前一类命中后不再落入后续分类
  - `upstream_unavailable_retry` 处理所有非 Capacity 的 HTTP 502/503，以及命中 `endpoints` 路径上的 transport `TypeError("fetch failed")`；后者没有可伪造的上游 HTTP 状态，每次重试都会创建新的真实 attempt
  - `http_4xx_retry` 排除 429；`http_5xx_retry` 排除 502/503；列表外路径不应用六组策略，transport 失败直接返回稳定 `502/upstream_error/upstream_fetch_failed`
  - `error_message_retry` 是最后兜底，只匹配受支持 JSON/SSE 结构中的非空 `error.message`
  - `max_retries` 表示该分类在一次外层请求内允许的额外 dispatch 次数；六组预算互相独立，不消耗 `guard_retry_attempts`
  - `interval_ms` 是每次该分类重试前的固定等待毫秒数；等待受客户端断连和 `latency_guard.total_timeout_ms` 约束。HTTP/SSE 策略耗尽后按兼容终态透传或返回 502；transport 没有可透传响应，关闭、耗尽或间隔无法落在总 deadline 内时返回稳定 `upstream_fetch_failed` 502
- `capacity_error_action` / `http_429_action`
  - 旧配置/API 兼容字段，新管理页不再显示；显式使用旧字段时仍保留透传、返回 502、重试后透传和重试后返回 502 语义，写盘重启后也不降级
  - 新 retry 对象决定是否重试、次数和间隔；兼容动作只保留耗尽后透传或返回 502 的旧终态语义。新管理页保存时会将兼容终态归一为透传
- `latency_guard`
  - 默认 `enabled=false`；禁用时不创建策略超时计时器，`0` 表示单独关闭对应阈值
- `first_progress_timeout_ms` 限制每次已派发 attempt 等待首个有效输出的时间；计时从本地 header/request 准备完成、紧邻真实 fetch 时开始，本地准备耗时不会伪装成上游首字超时；lifecycle、心跳、元数据和 encrypted reasoning 不算 progress，非空文字、commentary、final answer、tool/function call 算 progress
  - `first_progress_action` 只允许 `return_502` 或 `retry_then_502`
  - `total_timeout_ms` 是从首次上游派发开始、跨所有内部 attempt 的硬截止线；触发后不再重试
  - 未透传时可安全返回 502；已经透传时只能终止连接并记录明确 timeout 动作
- `retry_upstream_capacity_errors`
  - 旧配置兼容字段，不再是新配置动作真源
  - 显式 `false` 且缺少 `capacity_error_action` 时迁移为 `pass_through`；显式 `true` 时迁移为 `retry_then_pass_through`
  - 新旧 Capacity/429 字段全部缺失时直接使用声明默认对象，不按旧迁移规则生成 `interval_ms=0` 的策略
- `stream_action`
  - 默认 `continuation_recovery`
  - `strict_502`：标准保护；命中当前拦截规则后在网关内重试，耗尽 `guard_retry_attempts` 后返回 `502`
  - `disconnect`：兼容旧行为；若命中发生在已透传 chunk 之后，则直接断开连接
  - `continuation_recovery`：仅当 `reasoning_tokens` 主规则命中时，对 Responses 流式请求优先尝试安全续写；续写次数同样受 `guard_retry_attempts` 控制，不限定特定 token 公式；续写请求删除 `previous_response_id`，只显式 replay 原始 input 并追加 commentary marker，默认不自动请求 `reasoning.encrypted_content`，续写 replay 会过滤原始 input 中的 reasoning item / `encrypted_content`，安全模式下即使原请求显式 include 且本轮未命中，也会在下游响应和本地请求摘要中剥离 `encrypted_content`，也不 replay 命中轮 encrypted reasoning item；多次安全续写会折叠成一个下游 SSE，避免客户端只看到最后一轮、收到多个 completed/DONE，或看到截断轮 reasoning/final/tool
  - `continuation_recovery` 只适用于 `reasoning_tokens` 主规则 + Responses 流式路径；`final_answer_only_high_xhigh`、Chat Completions、非流式响应不走续写恢复；达到尝试上限后仍命中时，会返回既有拦截状态
  - 运行状态里的续写成功率按 `continuation_recovery_success_count / continuation_recovery_count` 计算；`continuation_recovery_count` 是尝试次数，`continuation_recovery_success_count` 是最终成功透传的客户端请求数，没有触发续写时显示 `0.00%`
- `log_match`
  - 是否记录命中日志
- `active_probe.enabled`
  - 是否开启主动探针
- `active_probe.target_families`
  - 可分别选择 `gpt-5.4`、`gpt-5.5`、`gpt-5.6-sol`、`gpt-5.6-terra`、`gpt-5.6-luna`
  - 三个 5.6 目标分别保存结果，不能用统一 `gpt-5.6` 名称覆盖真实变体
- `active_probe.endpoint_candidates`
  - 主动探针优先使用的上游路径
- `active_probe.long_context`
  - 长上下文硬契约探针配置
  - `target_input_tokens` 默认 `460000`，探针会按真实 `usage.input_tokens` 口径校准预算并落证据
- `active_probe.image_input`
  - `gpt-5.5` 图片输入硬契约探针配置
- `active_probe.response_structure`
  - 响应结构辅助探针配置
- `active_probe.identity_consistency`
  - 身份一致性辅助探针配置
- `active_probe.knowledge_cutoff`
  - 训练截止日期 / 知识表现辅助探针配置

改完后重启：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start-gateway.ps1 -RestartIfRunning
```

```bash
bash ./scripts/start-gateway.sh --restart-if-running
```

如果你已经打开管理页，优先直接在页面里改；少数未暴露成页面输入项的字段，例如 `continuation_marker_text`，再通过 `config.json` 或配置 API 调整。

## 并发与日志写入

当前 gateway 是 Node.js 单进程异步 HTTP 代理：

- 可以同时处理多个 Codex 请求；每个请求都会独立读取请求体、请求上游、检查响应并更新统计。
- `guard_retry_attempts` 的内部重试是按单个客户端请求独立计算的，不会和其他并发请求共享重试次数。
- 日志写入使用同一个进程内 `WriteStream` 追加到日志文件；在当前单进程模型下，日志写入会按事件循环顺序排队，不会出现多进程同时抢写同一个日志文件的问题。
- UI 实时日志来自内存里的 `log_entries`，文件日志和 UI 日志都会记录同一类事件。
- UI 请求列表来自独立的进程内环形列表，最多保留 100 个外层代理请求；超过上限时优先淘汰最旧终态，较小显示条数也优先包含正在请求的条目。状态按 `preparing -> running -> completed/failed` 收口，只有最终客户端 HTTP 2xx/3xx 且动作非失败时为 completed；透传 429/5xx、请求体超限、transport 失败和 gateway 最终返回 502 都归为 failed。内部重试不会重复创建外层记录，而是聚合为同一请求的 attempt；Token 为已完成 attempt 的累计 usage，Responses 的 `input_tokens` 与 Chat Completions 的 `prompt_tokens` 都作为 API 输入总量，缓存输入是输入子集，缓存创建按上游独立字段保存，二者都不会重复计入总 Token。列表和详情只在显示层把“输入”计算为总输入减缓存输入，列表按实际存在的数据动态省略缺失子字段；推理 Token 是输出 Token 的子集，缺失上游 total 时按 input + output 回退计算。TPS 采用最新已完成 attempt 的上游 usage 口径，上游未返回 usage 时显示未知。`intercepted` 表示任一 attempt 曾由 gateway 接管；只有最终客户端 2xx/3xx 成功且最终 attempt 未拦截时才显示“已恢复”，运行中或最终失败不会提前显示恢复。列表摘要不携带正文；详情在白名单元数据和最近 25 次 attempt 之外，返回客户端原始请求正文与最终实际写给客户端的响应正文预览，每侧最多 `64 KiB`。正文不做字段脱敏，详情会格式化普通 JSON 与 SSE `data:` 中的 JSON；超长正文返回未脱敏的有界前缀，超长、二进制和未完整结束状态会显式标记。失败摘要仍只保留格式受限的 `type/code`，不返回不受控的上游 `error.message` 或请求头中的 Authorization/Cookie。URL 中常见敏感 query 参数值仍替换为 `REDACTED`，但正文、链接和其余 query 都可能包含敏感业务内容，整个管理面仅限可信单用户 loopback；进程重启后全部清空。

需要注意：

- 严格流式拦截模式会先缓存上游 SSE，再决定透传、内部重试或返回 `502`；并发流式请求多、响应很大时，内存占用会增加。
- `intercept_rule_mode=none` 且未启用响应超时保护时会边读边透传，不等待 `response.completed`；启用超时保护时只缓存首个有效输出前的 lifecycle/metadata，写入前严格检查固定上限 `1MiB`，将越界时先刷已有前导块并直接写当前 chunk，不会瞬时超限。
- 请求体会按 `request_body_limit_bytes` 先读入内存，默认限制是 `100MB`。
- 超过 `request_body_limit_bytes` 的请求会被本地 gateway 直接拒绝，并返回 `413 request_body_limit_exceeded`；这类情况不是上游故障。
- 当前 `log_entries` 是本次启动以来的内存累计；长时间高频运行会增加内存占用。
- 当前实现不支持公网、远程管理或高 QPS 部署。仅增加反向代理并不能补齐认证、授权、CSRF、CSP、任务配额和数据访问隔离；这些能力需要独立安全设计与实现后才能改变部署边界。

## 其他机器如何应用

在其他 Windows 机器上：

1. 复制整个仓库目录
2. 确保本机有 `Node.js 18+`
3. 不需要安装 `cc-switch`，也不需要使用 `cc-switch` 路由模式
4. 在仓库根目录执行 `powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1`
5. 如需回滚，优先在 UI 里点“恢复 Codex 原设置并关闭网关”；脚本级回滚仍可执行 `powershell -ExecutionPolicy Bypass -File .\scripts\restore-codex-config.ps1`

在其他 macOS / Linux 机器上：

1. 复制整个仓库目录
2. 确保本机有 `bash`
3. 确保本机有 `Node.js 18+`
4. 不需要安装 `cc-switch`，也不需要使用 `cc-switch` 路由模式
5. 在仓库根目录执行 `bash ./scripts/launch-ui.sh`
6. 如需回滚，优先在 UI 里点“恢复 Codex 原设置并关闭网关”；脚本级回滚仍可执行 `bash ./scripts/restore-codex-config.sh`

运行时状态默认写到当前用户目录：

```text
Windows: %USERPROFILE%\.codex-retry-gateway
macOS / Linux: ~/.codex-retry-gateway
```

## 验证状态与边界

- 当前权威验证命令和前置条件见 `build.md`；四套 E2E 仍按文档顺序串行运行。
- `scripts/test-gateway-e2e.mjs` 覆盖四个默认 endpoint、SSE/非流式、策略与 analytics；三个生命周期 E2E 覆盖 Windows/Unix install、launch、PID 身份、回滚和 restore。
- 这些 UI 断言主要基于 Node `fetch`、`vm.Script` 和 fake DOM，不等同于可见真实浏览器验收。
- 2026-08-09 本轮在隔离动态端口完成 `test-request-links.mjs`、`test-upstream-error-policy.mjs`、`test-pre-dispatch-client-disconnect.mjs`、`test-install-restore.mjs`、`test-launch-ui.mjs` 和 `test-launch-ui-unix.mjs`；Node 语法、JSON、PowerShell 7/5.1 AST 也通过。完整 `scripts/test-gateway-e2e.mjs` 已使用本机现有 SQLite CLI 尝试执行，但在进入本轮重试场景前被工作区既有模型目录测试 WIP 阻塞：测试期待 `/backend-api/codex/models` 返回 200，当前 gateway 返回 404。未启动、访问或替换真实 `127.0.0.1:4610`，不能把该完整 E2E 声明为通过。
- `.github/workflows/macos-smoke.yml` 声明 push/PR trigger、macOS/Node 20 和 Unix launch smoke，但没有 `workflow_dispatch`。2026-08-08 GitHub API 显示上游 workflow 为 `disabled_manually`；当前 fork API 返回已注册 workflow 数为 0。远端状态可能变化，重新启用后由下一次符合条件的 push/PR 触发。
- 带日期的历史实测、问题根因和旧 PASS 保留在 `err.md`；判断当前版本时必须以当前 commit 的重新执行结果为准。
