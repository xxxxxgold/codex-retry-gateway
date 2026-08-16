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
.\start.cmd
```

PowerShell 直接入口：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1
```

macOS / Linux:

```bash
bash ./scripts/launch-ui.sh
```

Windows 根入口由 `start.cmd` / `stop.cmd` 组成；两个 CMD 使用同一模板选择 PowerShell、传递退出码，并分别调用 `scripts\one-click-gateway.ps1 -Action Start|Stop`。一键控制器只负责缺失安装状态的安全恢复和动作分派，正常生命周期仍委托 `launch-ui.ps1` / `restore-codex-config.ps1`。启动动作会自动完成：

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
  - `state.json` 丢失但 Codex 仍指向 gateway 时，一键控制器只在当前 provider、磁盘 upstream、同 provider 备份、health/status 进程身份及 config/state/log 路径全部一致时重建标准 state；PID 文件同时丢失时可从已绑定 runtime 恢复 PID。任一证据不一致都会拒绝，不猜 upstream、不误杀进程
  - stop/restore 在 `config.json` 丢失时会通过 state 地址重新绑定 PID；空、死亡或无效 PID 会清理，只有“PID 仍存活但无法证明属于 gateway”时才保留 PID/state 并拒绝误杀
  - 已验证身份的普通 stop 会在终止前最多等待 `2500ms`，让拦截错误的 `pending_write` 正常落盘；接口不可用、持久化 degraded 或等待超时时仍按 best-effort 停止，异常终止不承诺最后一轮记录零丢失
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
.\start.cmd -NoOpen
```

```bash
bash ./scripts/launch-ui.sh --no-open
```

常用参数：

- Windows 参数：
  - `-CodexConfigPath`
  - `-StateRoot`
  - 启动专用：`-ListenHost`、`-ListenPort`、`-NoOpen`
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
.\stop.cmd
```

PowerShell 直接入口：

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

> **安全边界**：管理读取 API 仍没有认证或授权，页面也没有 CSP。管理写操作现在要求请求来自 loopback peer；浏览器携带 `Origin` 时还必须精确匹配当前 loopback host/port，CLI 未携带 `Origin` 时仍可调用，因此这不是完整的身份认证或通用 CSRF 防护。只允许在可信单用户环境监听 loopback；不要使用 `0.0.0.0` / `::`、端口映射、反向代理、隧道或远程转发暴露。状态接口会返回真实 upstream 和本机绝对路径，请求详情还会返回有界、预览层未做通用字段级二次脱敏的请求/响应正文，因此管理面整体必须按敏感数据处理；Pool 最终响应中的所选 account credential 会在进入预览层前先被替换。当前两个模型/探针表格还有未修复的动态 `innerHTML` 注入风险，详见项目真源和 `err.md`。

页面里可以直接做这几件事：

- 打开顶部 `TG群：https://t.me/AI_INPUT_IM` 入口
- 看当前监听地址、真实上游、当前 provider、当前 Codex base URL
- 看本次 gateway 启动以来的实时统计
  - 代理请求总数
  - 被检查响应总数
  - 当前规则命中总数
  - 降智拦截总数
  - 降智拦截占比
  - 流式 / 非流式规则命中次数
  - 流式 / 非流式降智拦截次数
  - 流式 / 非流式重试拦截次数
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
- 开关请求并发上限，并设置 `max_concurrent_requests` 的有效范围 `1..64`；默认开启、默认上限 `15`
- 在“正在请求”下方按页查看“排队中”请求的 FIFO 位置、等待时长和入队时间；关闭上限后页面显示“不限”并立即放行既有 waiter
- 热添加、编辑、启用、禁用或删除 provider/account，设置 priority、weight、provider/account 并发、状态域、Provider 内精确模型改写和 write-only Bearer 密钥操作
- 在 `priority_overflow` 与 `weighted_share` 之间切换；设置全局真实 fetch 并发、每轮/每请求切换预算，以及 `1..100` 的 admission waiter 上限
- 独立开关 cooldown、circuit breaker、模型路由和 Responses affinity，查看 provider/account/route 的 inflight、排队、cooldown、breaker、half-open、恢复和 draining 状态
- 按精确 provider/account/route scope 立即解除 cooldown 或 breaker；解除只进入单探针 half-open，不提供默认“全部解除”
- provider-pool 草稿保存使用 `config_revision` CAS；revision 冲突会保留本地草稿，只有显式刷新才接受外部胜出配置，账号密钥输入在成功保存后立即清空
- 动态查看进程内当前保留的全部代理请求（安全上限仍为最近 100 条），并按“正在请求 / 成功 / 失败”分表展示生命周期、拦截结果、HTTP、attempt/retry、input/cached input/cache creation/reasoning/output/total Token、输出 TPS 与耗时。管理页不再提供或持久化额外的“显示条数”筛选；正在请求的条目在 100 条滚动淘汰时优先保留。三表把 `reasoning_tokens` 显示为“推理Token”，并在请求主单元显示从 `x-codex-turn-metadata` 或请求 `metadata` 提取的有界 session 标识；详情同时显示完整 session/turn。只有最终客户端 HTTP 2xx/3xx 记为成功，透传 429/5xx 仍记为失败。标题旁的“当前并发”与三表使用同一次 request-links 快照，表示当前 active 外层请求数；status 中按上游 attempt 维护的 active 指标只保留在运行统计说明中，不覆盖请求表。点击请求可查看最近 25 次 attempt，以及客户端原始请求和最终实际返回内容的进程内预览。管理 API 保留上游总输入口径；列表与详情的“输入”显示为总输入扣除缓存输入后的非缓存输入，缓存输入和缓存创建分别显示，列表中缺失的 Token 子字段不会输出占位段。每侧正文最多保留 `64 KiB`，详情会格式化普通 JSON 与 SSE `data:` 中的 JSON；截断 JSON 会在有界词法扫描成功时继续按结构换行，但不会补造缺失的闭合字符。截断时页面同时显示“已保留字节数 / 原始总字节数”；“传输已结束”只说明请求或响应已经收完，不代表预览没有截断。预览构建层不做通用字段级二次脱敏，`redacted=false` 也只描述这一层；Pool 最终响应在写给客户端前已经替换所选 account credential，Responses 安全路径的 `encrypted_content` 剥离仍独立生效。超长或二进制内容会明确标记。链接会移除 userinfo/hash，并把常见敏感查询参数值替换为 `REDACTED`
- “拦截报错”按 Codex `session_id` 聚合同一会话的真实上游拦截 attempt；无法识别 session 时按 `gateway_request_id` 隔离，不会把不同未知会话合并。展开会话组后，含上游策略错误预览的记录可点“查看返回”，查看 gateway 实际接管的该次上游 JSON 或 SSE 错误前缀。该预览最多保留 `64 KiB`、标记原始字节数/截断/传输结束状态；预览构建层不再二次脱敏，但 Pool attempt 的所选 account credential 已在进入 parser、policy、health、request-link、拦截错误和客户端写出前被替换。该内容仅针对真实 fetch 已开始且被 gateway 接管的错误响应；不会保存请求正文、正常回答、Authorization、Cookie、完整 turn metadata、headers、stack 或不受控的 `failure_summary.message`。错误快照持久化到状态目录，启动、写入和每次查询前都会按 `[当前时间-7天, 当前时间+5分钟]` 滚动裁剪，并仅保留全局最新 2000 条；5 分钟未来容差用于本机时钟偏差，远未来记录不会挤占当前配额。启动只读取普通且不超过 `16 MiB` 的原始快照，JSON 中原始 records 最多 4000 条，超限以空 degraded store 继续服务。持久化 I/O 异常只会把页面标记为 degraded，不会改变代理、重试或 SSE 语义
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
- 六组策略的预算互相独立且默认全部开启；Capacity、HTTP 429、HTTP 502/503、其它 4xx、其它 5xx 默认各重试 `36000` 次，结构化 `error.message` 默认重试 `10` 次，固定间隔均为 `30000ms`。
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
- 当前规则命中总数表示命中当前 reasoning 拦截规则的次数，不等于降智拦截次数；默认规则模式是 `reasoning_tokens`，命中值默认来自完整 `518*n - 2` 公式，也可切回手动 `reasoning_equals`；切到 `final_answer_only_high_xhigh` 后则按 high/xhigh 的 final answer only 结构计数并排除普通 `reasoning_tokens=0`；`none` 不产生 reasoning 规则命中，但仍完整采集；`stream_action=continuation_recovery` 只改变流式命中后的处理动作，不改变规则命中口径
- 降智拦截占比 = reasoning 规则实际拦截次数 / 被检查响应总数；六组错误重试策略、响应超时和检查上限不会进入该分子
- 流式 / 非流式重试拦截只统计六组错误重试策略吞掉重试或改写为 502 的真实上游响应；transport `fetch failed` 没有可拦截响应，不计入这两个卡片
- 关闭某一类 reasoning 拦截后，该类命中仍会继续计入规则命中与模型一致性观测，但不会计入降智拦截
- `guard_retry_attempts` 是 reasoning 普通重试、Responses 续写恢复和首个有效输出超时的共享内部追加尝试预算；六组错误策略不消耗该预算
- 运行状态里的“续写次数”表示本次 gateway 启动以来实际触发 Responses 流式续写恢复的次数；“续写成功率”表示成功透传的客户端请求数 / 续写尝试次数
- 续写恢复命中后，命中轮会计入降智拦截；网关丢弃中间命中轮 lifecycle、reasoning item、tentative final answer、message、tool call、`response.completed` 与 `[DONE]`，最终只保留干净完成轮自带的 `response.created` / `response.in_progress` / `response.completed` / `[DONE]`；后续轮再次命中会继续安全续写，直到 `guard_retry_attempts` 耗尽；只有最终成功透传给客户端时，才计入续写成功，耗尽后仍命中则返回 `502`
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
- 网关内部重试的每次上游尝试都会计入代理请求总数；每次拿到并检查的响应都会计入被检查响应总数；reasoning 规则吞掉重试或最终拦截只进入降智拦截，六组错误策略吞掉或改写的响应只进入重试拦截，二者不混算
- 命中日志里的 `action=internal_retry remaining=N` 表示本次命中只在网关内部吞掉并继续重试，没有把失败状态返回给 Codex；`action=return_status_502` 才表示已经达到重试上限或配置为 `0`，本次会对 Codex 返回拦截状态
- `context_compaction` 样本会保留在大盘和导出里；只有实际豁免的 `reasoning_tokens=0` 样本会写入 `intercept_exempt_reason=context_compaction`，其它值仍会计入当前规则命中和降智拦截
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

### 观测数据保存与磁盘占用

- 默认 `observability.persistence_mode=lightweight`：reasoning analytics 和“拦截报错”只保存在当前 gateway 的内存中，管理页可立即查看；重启后自然清空，不创建或重写 analytics / `intercept-errors.json` 文件。
- 在管理页“拦截规则 -> 观测存储与日志”可直接选择“只放内存”或“审计写入硬盘”，并设置 analytics / 拦截错误的条数、MB、最长等待秒数和内存上限，以及 `gateway.log` 的 KB、秒数、单文件 MB、总保留 MB、慢盘队列 MB。保存后立即作用于正在运行的 gateway，不需要重启。
- 同一进程内的配置保存会按顺序合并到最新配置，`config.json` 先写同目录临时文件再原子替换；磁盘写入失败时该次配置不会应用，管理页会收到稳定的本地错误，不会回显磁盘路径。
- 需要跨重启留档时选择 `audit`：默认 analytics 累计 `100` 条、约 `32MB` 或等待 `10` 秒任一条件达到后，按日期串行批量写入；拦截错误累计 `20` 条、约 `1MB` 或等待 `2` 秒后批量写入。由纯内存切换到 audit 时，已有内存数据会按新阈值进入批量写队列，拦截错误会先合并已有审计快照，避免覆盖历史记录。每个日期同一时刻只会有一个写入任务，先写临时文件再原子替换正式文件。
- 不是“攒几百 MB 才一次性写”：默认 analytics 待写内存上限是 `64MB`，可配置最高 `256MB`；拦截错误默认 `16MB`，最高 `64MB`。超过上限会优先促使审计模式刷盘；磁盘持续失败时只保留最新的有界数据并记录告警，不能无限占内存。
- 在“只放内存”模式把 analytics 或拦截错误的内存上限调小后，已有的超额内存数据会立即从最旧记录开始裁剪；不会等待下一条请求才生效，也不会因此创建审计文件。
- 上述批量阈值、内存上限及日志批量/轮转参数都可在 `config.json` 的 `observability` 中配置，完整字段见 `config.example.json`。新增 `logs.queue_max_bytes` 控制慢盘时文件日志最多占用的待写内存，默认 `4MB`，允许 `64KB..64MB`；`logs.flush_byte_threshold` 会自动收敛到不超过队列、单文件和总保留上限。
- 正常关闭或恢复时，gateway 会在最多 `2500ms` 的预算内先等待已经进入的请求完成，再刷出最后一批审计数据；新进请求会返回 `503 gateway_shutting_down`。
- `state.json` 不属于 analytics。它是安装、启动、停止和恢复 Codex 原始 `base_url` 时的恢复账本，默认位于状态目录根部，例如 `%USERPROFILE%\.codex-retry-gateway\state.json`。管理页会读取它显示 provider、备份和当前 Codex base URL，但约 `3` 秒内复用同一份内存缓存，避免每次刷新都读文件。
- 管理页的实时状态、请求列表、拦截错误和日志仍约每 `2` 秒刷新；reasoning 历史统计和历史导入改为约 `30` 秒刷新，切换到后台标签时暂停。带日期范围的 analytics 文件只在选择范围或较低频历史刷新时读取，不再跟实时列表一起每两秒扫描。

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

## 动态供应商池与热切换

`provider_pool.enabled=false` 时保持原有单 `upstream_base_url` 行为，客户端 `Authorization` 继续按 legacy 路径透传。开启后只动态调度 `/responses`、`/v1/responses`、`/chat/completions` 和 `/v1/chat/completions`；其它普通代理路径稳定返回 `404 provider_pool_endpoint_unsupported`，不会意外把客户端密钥转发给 legacy upstream。

Pool 模式当前只允许 loopback 部署。客户端可以携带任意 Authorization，也可以不携带；网关在每个真实 fetch 前删除客户端认证 header 和 `Cookie`，只注入被选 account 的 Bearer credential，取得 Pool lease 的响应不向客户端转发 `Set-Cookie`。该双向隔离只适用于 Pool；`provider_pool.enabled=false` 的 legacy 路径继续透传客户端 Cookie 与上游 Set-Cookie。provider 密钥的持久化明文只保存在受保护的 `config.json`，运行时仅在进程私有 raw config、snapshot 和 lease 中使用；status、配置响应和管理页只返回 `credential_configured` 与固定脱敏预览。若上游回显所选 key，gateway 会在任何 parser、policy、health、request-link、拦截错误或客户端写出前精确替换；替换过程新合成的完整 key 也会继续移除，并删除因正文可能改写而失效的长度、digest、validator 和 range 响应头。Pool 上游若返回 `206 Partial Content`，gateway 无法在可能改写正文后继续保证 range 语义，因此会先取消未消费正文，再稳定返回 `502 provider_pool_partial_content_unsupported`，不会静默改成 `200` 或隐式切换候选。

调度与并发合同：

- `priority` 数值越小越优先。`priority_overflow` 会在高优先级 provider 满载、冷却、熔断或无可用账号时向下一候选溢出；同 priority provider 按 `(inflight + 1) / effective_concurrency` 选择 normalized least-load，并在成功 grant 后稳定轮转。
- `weighted_share` 只在同一最高可调度 priority tier 内按确定性 SWRR 分配。恢复阶段使用 `weight * recovery_factor_bps` 的 fixed-point credit；只有 health/composite reservation 成功才提交 credit，失败 reservation 不改变公平状态。B 冷却或熔断后立即移出候选，A/C 的有效权重重新归一；B 恢复只影响未来 dispatch，不抢占正在运行的请求。
- health reserve 可能在同一同步调用栈内唤醒其它 waiter。scheduler 使用内部 selection revision 识别 reserve 前 proposal 是否已经过期；过期 proposal 会先释放已取得的 half-open probe token，再按最新容量、健康、tier 和公平状态重选。只有最终成功 reservation 才提交 SWRR credit、priority/account 游标和真实 fetch 计数。
- 外层 logical request、全局真实 fetch、provider 和 account 是四套独立 hard cap。retry wait 继续持有 logical lease，但不占 global/provider/account lease；SSE 主动 cancel/abort 会等待 cleanup 完成或最多 1000ms 的有界 cleanup 点后才释放 physical lease。
- admission waiter 默认最多 100，可在 `1..100` 内调低。已接纳 waiter 没有 gateway timeout，会一直等到获准、客户端断开或 gateway shutdown；队列已满时立即返回 `503 gateway_queue_full`，且不读取完整正文、不创建 attempt、不调用上游。

健康与路由合同：

- cooldown 与 circuit breaker 是两个独立热开关。401/key error 只冷却 account，429 默认先冷却 account，model/capacity error 只冷却 route，满足阈值的 transport/5xx 才打开 provider breaker。
- 人工立即解除 cooldown/breaker 会进入只允许一个真实 probe 的 half-open；成功后 provider 按 25%/50%/75%/100% 渐进恢复，失败则重新打开。
- `provider_pool.model_routing.enabled` 是两层模型路由的共同热开关。关闭时忽略全局 `provider_rules` 和每个 Provider 内的模型改写，所有未受 Affinity 约束的新 dispatch 使用 `default` tier 与客户端原始 model。
- 第一层 `provider_pool.model_routing.provider_rules` 以大小写敏感的 exact `requested_model` 选择 Provider 集合。`exclusive` 只允许 `provider_ids` 中的 Provider；`fallback` 优先使用其中当前可调度的 `preferred` 候选，全部因静态条件、容量、健康或本轮排除不可用时才进入未列 Provider 的 `fallback` tier。`provider_ids` 的数组顺序不表示 priority 或 weight；tier 收敛后才复用 Provider 的 priority、SWRR、账号 least-load、健康与并发规则。
- 第二层在每个候选 Provider 内执行 exact `requested_model -> routed_model` 改写；例如 A 可把 `gpt-5.6-sol` 改成 `gpt-5.6-terra`。每次 attempt 都从客户端不可变的原始 model 重新计算，切换到 B 时不会链式使用 A 的改写结果。
- 无状态请求在尚未向客户端交付时，HTTP 401/结构化 auth、model、capacity、429、408/425、5xx，以及 HTTP 200 SSE 中可归类为 auth、model、capacity、429 或 5xx 的结构化 failure 或写前断流都可直接切下一个 candidate。任意 `response.failed` 不是单独的快切凭据。该 switch 使用独立预算，不消耗六组 error-policy 或 guard retry；已经输出 progress 后只记录未来 health，不切换、不重放、不拼接第二轮。
- Responses SSE 只有在 HTTP 2xx、观察到 `response.completed`、没有 `response.failed` / `response.incomplete`、inspection 无截断或超限残留、clean EOF 且客户端未 abort 时，才建立 affinity binding 并记 health success；`[DONE]` 只是可选 framing。失败、incomplete 或截断流不会因 HTTP 200 被误记成功；仍可归类的结构化 family 按原 scope 记失败，其余保持 `no_change`。

Responses affinity 仅保存在当前进程内存，不写 config、state、analytics 或其它文件。同一 provider 下省略 `state_scope_id` 的账号默认各自使用 account ID，只有显式写成相同 scope 才共享状态域。有效 hit 优先于当前全局规则，继续固定原 provider/account/route/routed model，并记录 `provider_rule_tier=affinity`、rule ID/mode 为 `null`；即使等待容量或健康恢复，也始终精确 pin 原 binding。miss/stale discovery 才使用当前 snapshot 的规则和 tier；同一 runtime 的 discovery waiter 每次 wake 都重算当前 preferred/fallback tier 和 concrete account，同时保留已经明确拒绝的状态域。discovery 顺序是“当前可 dispatch preferred scopes -> 当前可 dispatch fallback scopes -> 暂不可 dispatch 的静态 remainder”；暂不可用的 preferred remainder 不会阻断当前可用 fallback，但仍可 dispatch 的 preferred 绝不会排到 fallback 后面。

Affinity 请求任务使用仅存在于 gateway/runtime 内存中的显式 provenance：`binding_hit|discovery_constraint|null`，不会从 `provider_rule_tier` 反推，也不会进入 public telemetry、配置、日志、analytics、状态文件或 Affinity binding。discovery 的枚举模拟和 concrete constraint lease 都使用真实 SWRR 状态的副本，不改写运行时 `weightedActiveIds/weightedCredits`；普通 weighted dispatch、恢复权重和有效 binding hit 继续遵守原公平合同。每个候选都原样收到客户端 `previous_response_id`，网关不会删除、置空或改写它；既有 continuation recovery 仍只删除自己的内部续写副本中的该字段，两套行为互不混用。只有明确的 machine-readable `param=previous_response_id` state-not-found 才尝试下一个独立状态域；所有候选都明确不认识时返回 `409 response_affinity_unresolved`。

Affinity discovery 每次调用建立 Provider/scope 局部索引并增量维护 account/provider selector。合法上限 `128` 个 Provider × 每个 `256` 个 Account 的 `32,768` 个候选不再经过旧的 `O(P*N^2)` 重复全表扫描。真实 reservation loop 也只预建一次 Provider-local 静态索引；为了在同步 health wake/reentry 后重新判断动态 eligibility，每轮仍重新执行 health/cap/tier 选择，因此连续 `K` 次 reservation rejection 的最坏边界有意保留为 `O(NK)`。

每个真实 attempt 都公开 `provider_rule_id`、`provider_rule_mode` 和非空 `provider_rule_tier`。tier 只允许 `exclusive`、`preferred`、`fallback`、`default`、`affinity`；`default` / `affinity` 的 rule ID/mode 必须为 `null`。这些字段出现在 request-link 详情的 `attempts[]` 与 status 的 `reasoning_behavior.recent_samples[]`，不会进入候选、健康、runtime 或 Affinity binding identity。

管理配置更新使用完整 public provider-pool snapshot、`expected_revision` 和每个账号一条 `credential_ops: keep|replace|clear`。`provider_rules` 是可公开的非 secret 配置；成功时先原子写盘再发布新 runtime snapshot。规则增删、切换开关、降低 cap、禁用/删除 provider 或替换 credential 只影响未来 dispatch、被唤醒 waiter/retry 和新 discovery，不抢占在途 lease/fetch/SSE；旧 runtime identity 会 draining 到引用归零。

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
- `max_concurrent_requests_enabled`
  - 默认 `true`；开启时普通代理外层请求按全局 FIFO 使用执行槽位，关闭时表示不限并发
  - 关闭时已排队请求会立即按 FIFO 放行，新请求不再排队；数值字段仍保留，重新开启后继续生效
- `max_concurrent_requests`
  - 默认 `15`，只接受 `1..64` 的十进制安全整数
  - 上限只影响尚未获准执行的普通代理请求；调低不取消已运行请求，调高立即按 FIFO 放行更多 waiter
- `config_schema_version` / `config_revision`
  - 当前 schema 为 `2`；revision 从 `1` 开始，只由成功的管理配置写入递增
  - provider-pool 更新必须携带最新 `expected_revision`，冲突返回 `409 config_revision_conflict`
- `provider_pool`
  - 完整示例见 `config.example.json`；它是磁盘 raw config 示例，不是管理 API 的 public projection。默认关闭；启用前必须替换全部 `REPLACE_WITH_*_PROVIDER_API_KEY` 占位符，开启时只允许 loopback，并要求至少一个 enabled provider 与一个已配置 credential 的 enabled account
  - `max_queued_requests` 默认 `100`、范围 `1..100`；`upstream_fetch_concurrency` 控制真实 fetch 全局 hard cap
  - `selection.mode` 支持 `priority_overflow` / `weighted_share`；provider/account 的 `max_concurrency` 分别限制各自真实 fetch
  - `model_routing.enabled` 同时控制全局 Provider 选择和 Provider 内模型改写；`provider_rules` 每项仅含唯一 `id`、唯一且大小写敏感 exact 的 `requested_model`、`exclusive|fallback` mode，以及非空、去重、引用当前完整 snapshot 中既有 Provider 的 `provider_ids`
  - `provider_ids` 可引用 disabled Provider，但 disabled Provider 不会成为运行时候选；数组顺序不表示 priority/weight。稀疏旧配置缺少 `provider_rules` 时只在内存/public snapshot 规范化为 `[]`，启动不会为此自动写盘或提升 schema version
  - `model_routing.enabled`、`cooldown.enabled`、`circuit_breaker.enabled` 和 `stateful_affinity.enabled` 均可热开关；affinity 数据始终仅在内存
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
  - 前五组默认 `{ "enabled": true, "max_retries": 36000, "interval_ms": 30000 }`；`error_message_retry` 默认 `{ "enabled": true, "max_retries": 10, "interval_ms": 30000 }`
  - 分类顺序固定为 Capacity、HTTP 429、HTTP 502/503、其它 4xx、其它 5xx、结构化 `error.message`；前一类命中后不再落入后续分类
  - `upstream_unavailable_retry` 处理所有非 Capacity 的 HTTP 502/503，以及命中 `endpoints` 路径上的 transport `TypeError("fetch failed")`；后者没有可伪造的上游 HTTP 状态，每次重试都会创建新的真实 attempt
  - `http_4xx_retry` 排除 429；`http_5xx_retry` 排除 502/503；列表外路径不应用六组策略，transport 失败直接返回稳定 `502/upstream_error/upstream_fetch_failed`
  - `error_message_retry` 是最后兜底，只匹配受支持 JSON/SSE 结构中的非空 `error.message`
  - `max_retries` 表示该分类在一次外层请求内允许的额外 dispatch 次数；六组预算互相独立，不消耗 `guard_retry_attempts`
  - `interval_ms` 是每次该分类重试前的固定等待毫秒数；等待受客户端断连和 `latency_guard.total_timeout_ms` 约束。HTTP/SSE 策略耗尽后按兼容终态透传或返回 502；transport 没有可透传响应，关闭、耗尽或间隔无法落在总 deadline 内时返回稳定 `upstream_fetch_failed` 502
- `capacity_error_action` / `http_429_action`
  - 旧配置/API 兼容字段，新管理页不再显示；显式使用旧字段时仍保留透传、返回 502、重试后透传和重试后返回 502 语义，写盘重启后也不降级
  - 新 retry 对象决定是否重试、次数和间隔；兼容动作只保留耗尽后透传或返回 502 的旧终态语义。新管理页保存时会将兼容终态归一为透传
  - 新旧字段全部缺失时，两组兼容动作默认均为 `retry_then_pass_through`，不得用 `pass_through` 覆盖已开启的声明默认对象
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
- 默认 `max_concurrent_requests_enabled=true`、`max_concurrent_requests=15`。开启时，普通代理外层请求从获得执行槽位到客户端最终收口一直占用同一个槽位；内部 transport、错误策略、reasoning 与续写重试及其等待都不提前释放或重复占用该槽位。
- 上限已满或已有 waiter 时，新普通请求按 FIFO 排队。排队发生在 request-link 创建后、完整请求体读取前，因此 waiter 不预读最高 `100MiB` 正文、不创建上游 attempt，也不增加 attempt 级代理总数或 active 指标。`health`、管理 UI/API 和主动探针绕过该闸门，普通 bypass 路径仍受它治理。
- admission queue 默认最多接纳 100 个 waiter，并可在 `1..100` 内调低；已满时第一个溢出请求立即得到 `503 gateway_queue_full`。已接纳 waiter 没有 gateway 自设等待超时，但客户端、中间代理、OS 断开或 gateway shutdown 仍可终止连接。关闭 logical concurrency 开关会立即 FIFO 排空既有 waiter，因此仍可能突然增加 attempt scheduler 压力。
- 排队客户端主动断开时立即原位移除，以 `client_disconnected`、零 attempt 收口；gateway 恢复、SIGINT 或 SIGTERM 开始关闭时，仍在排队的连接先收到稳定 `503/codex_retry_gateway_error/gateway_shutting_down`，已获准的请求再在现有关闭预算内完成。
- `/api/request-links` 把 admission queue 按 `queue_offset` / `queue_limit`（单页最多 `100`）分页，并返回准确的总数、位置和前后 omitted 数。页面只创建当前页 DOM；单请求 phase 还区分 `admission_queued`、`preparing`、`dispatch_waiting`、`running` 与 `retry_waiting`。“正在请求”的条数和 `当前并发 A / L` 或 `A / 不限` 均来自同一快照的 `active_count`。
- 日志写入使用同一个进程内 `WriteStream` 追加到日志文件；在当前单进程模型下，日志写入会按事件循环顺序排队，不会出现多进程同时抢写同一个日志文件的问题。
- UI 实时日志来自内存里的 `log_entries`，文件日志和 UI 日志都会记录同一类事件。
- 观测数据默认使用 `observability.persistence_mode=lightweight`，analytics 和拦截错误只保存在内存，重启后清空；需要跨重启保留时改为 `audit`。审计模式按数量、字节和最长等待批量落盘，并限制待写内存；这些阈值都可在 `config.json` 的 `observability` 中调整。文件日志也先进入内存 batch，默认累计 `64KB` 或等待 `500ms` 后合并写盘。日志文件达到 `50MB` 自动轮转，当前文件和网关自己生成的归档合计最多保留约 `200MB`。启动和每次轮转时才扫描归档目录，不会每写一条日志就重新扫描文件夹；磁盘长期阻塞时，文件日志待写队列默认最多占用 `4MB`，可通过 `observability.logs.queue_max_bytes` 在 `64KB..64MB` 内调整。超出部分只保留在当前控制台输出，普通代理不等待日志落盘。
- UI 请求列表来自独立的进程内环形列表，最多保留 100 个外层代理请求；超过上限时优先淘汰最旧终态。管理页始终读取并显示当前进程内保留的全部条目，不再发送自定义 `limit` 或保存显示数量偏好；管理 API 的 `limit` 查询参数继续保留给其它调用方。状态按 `preparing -> running -> completed/failed` 收口，只有最终客户端 HTTP 2xx/3xx 且动作非失败时为 completed；透传 429/5xx、请求体超限、transport 失败和 gateway 最终返回 502 都归为 failed。内部重试不会重复创建外层记录，而是聚合为同一请求的 attempt；Token 为已完成 attempt 的累计 usage，Responses 的 `input_tokens` 与 Chat Completions 的 `prompt_tokens` 都作为 API 输入总量，缓存输入是输入子集，缓存创建按上游独立字段保存，二者都不会重复计入总 Token。列表和详情只在显示层把“输入”计算为总输入减缓存输入，列表按实际存在的数据动态省略缺失子字段；推理 Token 是输出 Token 的子集，缺失上游 total 时按 input + output 回退计算。TPS 采用最新已完成 attempt 的上游 usage 口径，上游未返回 usage 时显示未知。`intercepted` 表示任一 attempt 曾由 gateway 接管；只有最终客户端 2xx/3xx 成功且最终 attempt 未拦截时才显示“已恢复”，运行中或最终失败不会提前显示恢复。列表摘要不携带正文；详情在白名单元数据和最近 25 次 attempt 之外，返回客户端原始请求正文与最终实际写给客户端的响应正文预览，每侧最多 `64 KiB`。预览构建层不做通用字段级二次脱敏，`redacted=false` 不表示内容等于原始上游字节；Pool 最终响应中的所选 account credential 已在客户端写出前替换，Responses 安全路径的 `encrypted_content` 剥离仍独立生效。详情会格式化普通 JSON 与 SSE `data:` 中的 JSON；超长正文返回该处理后内容的有界前缀，并明确显示捕获字节数和原始总字节数。“传输已结束”和“内容已截断”允许同时出现，前者只描述传输生命周期。二进制和未完整结束状态也会显式标记。失败摘要仍只保留格式受限的 `type/code`，不返回不受控的上游 `error.message` 或请求头中的 Authorization/Cookie。持久化“拦截报错”额外保留的内容例外仅限 gateway 实际接管的上游错误 JSON/SSE 前缀，每条最多 `64 KiB`；会话组明细可点击“查看返回”显示该次处理后内容，不能把它等同为最终客户端响应或普通 request-link 详情。URL 中常见敏感 query 参数值仍替换为 `REDACTED`，但正文、链接和其余 query 都可能包含敏感业务内容，整个管理面仅限可信单用户 loopback；上述 request-links 进程内数据会在 gateway 重启后清空，持久化的拦截报错遵循独立的 7 天 / 2000 条保留规则。
- 上一条的 `100` 条上限只适用于终态历史裁剪；admission queued、preparing、dispatch waiting、running 与 retry waiting 不会被该裁剪淘汰。排队项单独分页，不混入三张执行/终态列表。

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
- 2026-08-15 已在临时 SQLite、临时 config/state 和动态非 `4610` 端口重新执行：完整 gateway E2E、11 套 provider-pool focused tests、3 套生命周期测试及 8 套相关集成回归均通过。旧 `/backend-api/codex/models` 本地目录场景不属于当前产品合同，已从 E2E WIP 移除；三套生命周期测试同时覆盖同一 provider 两账号的 live rehydrate、单次 revision 递增、双 credential 保留和 public status 无 secret。全程未访问、停止、重启或替换真实 `127.0.0.1:4610`。
- `.github/workflows/macos-smoke.yml` 声明 push/PR trigger、macOS/Node 20 和 Unix launch smoke，但没有 `workflow_dispatch`。2026-08-08 GitHub API 显示上游 workflow 为 `disabled_manually`；当前 fork API 返回已注册 workflow 数为 0。远端状态可能变化，重新启用后由下一次符合条件的 push/PR 触发。
- 带日期的历史实测、问题根因和旧 PASS 保留在 `err.md`；判断当前版本时必须以当前 commit 的重新执行结果为准。
