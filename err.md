# err.md

## 当前默认值说明

- 早期排错记录里出现的 `guard_retry_attempts=3` 是历史默认；当前项目默认以 `gateway.mjs`、`config.example.json`、`README.md` 和 `build.md` 为准，默认值已经调整为 `5`。
- `stream_action=continuation_recovery` 只让 `reasoning_tokens` 主规则命中的 Responses 流式请求进入安全续写；`final_answer_only_high_xhigh` 实验规则即使选择该动作，也只共用 `guard_retry_attempts` 做普通内部重试/最终拦截。

## 2026-08-16 显式路由的 Affinity discovery 必须动态重算且隔离公平状态

### 现象

- fallback rule 的 preferred Provider A 有 A1/A2 两个不同且当前可 dispatch 的状态域时，旧 discovery 会产生 `A1 preferred -> B fallback -> A2 preferred`，在 A1 返回 state-not-found 后过早访问 B。
- discovery 请求因容量或健康进入同一 runtime 的 waiter 后，gateway/runtime 曾冻结第一次 concrete constraint；A preferred 恢复或同 scope 的 A2 恢复时，waiter仍等待旧 B/A1。有效 binding hit 与 discovery 又曾依赖 `provider_rule_tier` 形状反推，来源合同不稳定。
- weighted discovery 枚举本身使用副本，但随后对 frozen discovery constraint 取得真实 lease 时仍会缩小真实 `weightedActiveIds` 并删除其它 Provider credit；暂不可用和 reserve 拒绝路径也可能清空 active set，改变下一次普通 SWRR grant。
- health `reserve()` 内部 refresh 可同步 wake waiter 并重入 scheduler。外层若继续提交 reserve 前的旧 fairness proposal，会重复选择同一 Provider、覆盖内层 credit/cursor；只比较 `nextLeaseId` 又漏掉“内层无 grant 但 active set 已变化”的情况，并可能泄漏 stale probe token。
- 旧 Affinity ordering 对每个输出 scope 反复按 Provider 扫描剩余全表，合法 `128x256=32768` candidates 可走 `O(P*N^2)`；reservation rejection loop 也曾为每个 Provider 重扫全局候选表。
- 带有效 `previous_response_id` 的 Affinity hit 命中 reasoning guard 时，旧流处理仍允许进入 continuation recovery；第二个真实 attempt 因内部 helper 删除该 ID 并追加 commentary marker，破坏了 Affinity 的不可变请求合同。
- gateway 每次热更新都会创建新 runtime；即使只改根级 `provider_rules`，旧实现也会重新初始化 SWRR active set/credit、priority grant cursor 和 Provider account cursor，导致 rule metadata 更新重置公平历史。

### 根因与处理

- discovery 不能复用普通 dispatch 的“一 Provider 一个 account”压缩结果再按全局 priority 追加 remainder。现在先建立 Provider/scope 局部索引，依次输出当前可 dispatch preferred、当前可 dispatch fallback、暂不可 dispatch static remainder；相同 state scope 去重。不可用 preferred remainder 可排在可用 fallback 后，但仍可 dispatch preferred 绝不晚于 fallback。
- gateway/runtime request task 新增仅内存的显式 `affinityOrigin=binding_hit|discovery_constraint|null`。binding hit 永远精确 pin 原 provider/account/route/model；只有 discovery waiter 注册同步 refresh hook，并在每次 wake 前用同一 runtime 重算 tier、concrete account 和候选顺序，同时保留已经明确拒绝的 state scopes。该字段不进入 public telemetry、binding 或落盘。
- discovery 枚举与 concrete constraint 的 weighted selection 都在真实 SWRR state 副本上运行，成功、暂不可用和 reserve 拒绝均不改写真实 active set/credit。正常 dispatch/recovery 仍按 fixed-point SWRR，只有最终成功 reservation 才 commit。
- 真实 runtime 为 selector mutation 维护私有 selection revision。health reserve 返回后发现 revision 变化时，立即释放本次 probe token并重新构建动态候选/tier；旧 proposal 不进入 rejection 集合，也不提交 credit/cursor/inflight。
- Affinity discovery 用增量 account/provider selector，每个 candidate 的 scope 和动态 health decision 每次 discovery 只计算一次，不再走旧 `O(P*N^2)`。reservation loop 只预建一次 Provider-local 静态索引；每轮仍重新评估动态 health/cap/tier，因此 K 次连续拒绝的最坏边界有意保留为 `O(NK)`。
- affinity 的每个上游 attempt 都从 immutable 客户端请求副本构造，`previous_response_id` 字节保持不变；进程内 binding 不持久化。continuation recovery 删除该字段的行为只作用于自己的内部续写副本，不属于 Affinity 路径。
- `handleStreaming()` 显式接收本请求是否必须保留 Affinity previous ID，并在流中命中与 EOF 命中两条分支都禁用 continuation recovery；此时复用普通 guard retry 和原始 immutable body。无 previous ID 的普通 Responses 续写仍保留原语义。
- runtime 工厂只在新旧 Provider Pool 除根级 `model_routing` 外深度等价时复制 weighted credit/active set、priority cursor 和逐 Provider account cursor；gateway 的管理热更新与惰性 replacement 都显式传入旧 runtime。Provider、账号、priority、weight、cap 或 Provider-local route 变化仍从新公平状态开始。

### RED 与防回归命令

- same-runtime waiter 的 RED 稳定报错为“同 runtime 恢复 preferred A 后必须刷新 discovery task 并立即授予 waiter”；gateway E2E 在修复前表现为只恢复 A 后仍被第一次冻结的 fallback B constraint 卡住。
- reservation 索引 RED 曾报告 `reservation loop 不得重复扫描候选总表，实际 callback visits=261888`。health 重入 RED 锁定 weighted/priority 的实际 grant 序列、无 inner grant 的 active-set mutation，以及 stale probe token 必须释放。
- Affinity continuation RED 稳定显示第二个真实 attempt 的 `previous_response_id` 实际为 `undefined`，预期为客户端 opaque ID；修复后两次 attempt 都保留 ID，第二轮也没有 commentary marker。
- rule-only reload RED 稳定显示新 runtime 的 `weightedCredits` 实际为 `[]`，预期保留旧 runtime 的非零 credit；修复后 weighted/priority/account 三类 cursor 都保留，权重变化负例仍从零开始。
- 以下是本缺陷的直接回归入口；必须使用当前工作区重新执行并记录结果，不能用本节历史 RED/修复记录替代本轮 PASS：

```powershell
node .\test\test-provider-pool-scheduler.mjs
node .\test\test-provider-pool-affinity-runtime.mjs
node .\test\test-provider-pool-hot-reload-runtime.mjs
node .\test\test-responses-provider-affinity.mjs
node .\test\test-provider-pool-leases-lifecycle.mjs
node --check .\provider-pool-runtime.mjs
node --check .\gateway.mjs
```

- pure runtime 用例覆盖 `128x256` candidates、Provider-local reservation 索引、显式 provenance、SWRR 零污染、same-runtime wake、selection revision 和 probe lifecycle；Responses E2E 使用临时 raw config/state、A/B 假上游和动态非 `4610` 端口覆盖 A/B tier 与 A1/A2 account 重算、B 零误派发、telemetry 一致和 `previous_response_id` UTF-8 字节保持。不得访问、停止或替换真实 `127.0.0.1:4610`。

## 2026-08-15 Provider 热更新、Responses 终态与 credential 脱敏必须共享 attempt snapshot

### 现象

- affinity discovery 已在旧 runtime 排队时替换 credential/base URL/state scope，旧 waiter 被 `runtime_replaced` 唤醒后仍携带旧 candidate identity；新 runtime 因严格 identity 不匹配返回 `503 provider_pool_no_eligible_candidate`。
- HTTP 200 SSE 的 `response.failed`、`response.incomplete` 或截断 EOF 虽然不会建立 affinity binding，但 health recorder 收到 `payload:null` 后仍按 2xx 记为 `success`，可能错误关闭 half-open 或推进 recovery。
- 恶意或误配置上游可在响应正文、header、跨 chunk SSE 和策略错误 message 中回显本次 Bearer key；若只依赖日志/header 字段脱敏，客户端、request-link、拦截错误、analytics 和日志仍可能保存 provider credential。
- 使用普通 `TransformStream.flush()` 保留跨 chunk 尾部时，源流异常不会调用 flush，安全尾字节会丢失并改变 delivery-committed 判断。改成固定保留 `credential.length - 1` 字节后，短 SSE 事件的结束分隔符又可能一直等到 EOF；上游保持连接时，gateway 连响应头和首 progress 都无法提交。
- 固定 marker `[REDACTED_PROVIDER_CREDENTIAL]` 本身可能包含合法短 key（例如 `CREDENTIAL`）；clean/error EOF 若原样 flush 尚未匹配完整的 key 前缀，也会泄漏可验证的 credential 片段。即使 marker 本身不含 key，原文尾部与 marker 开头也可能重新拼出完整 key。正文替换后继续透传旧 `ETag`、digest、validator 或 range metadata，还会对客户端声明已经失效的表示属性；仅删除 range metadata 却继续返回 `206 Partial Content` 同样会留下不完整协议语义。
- Pool 若保留客户端 Cookie 或上游 Set-Cookie，会把 A 的 session 带给 B；把共享 header helper 改成无条件过滤又会破坏 legacy 透传。`127.*` hostname 也不能仅凭字符串前缀当作 loopback，否则 DNS 名可能把 HTTP credential 发往远端。
- Windows 密集串行 E2E 中，端口探针 `listen(0)` 成功并关闭后，gateway 子进程重新绑定同一端口仍可能因 `TIME_WAIT` 竞态得到 `listen EACCES/EADDRINUSE`；这发生在任何 affinity 请求之前，不能误判为业务回归。

### 根因与处理

- discovery context 记录候选所属 runtime 与已明确拒绝的 state-scope key。runtime 变化后从当前 snapshot 重新生成冻结顺序，并只过滤已收到 configured code + `param=previous_response_id` 的相同状态域；credential/runtime identity 不进入状态域 key，weighted discovery 仍只使用 fairness credit 副本。
- health recorder 接受可选的显式 `successfulResponse`。Responses SSE 只有 `response.completed`、无 failed/incomplete、无截断、clean EOF 且客户端未 abort 时传 `true`；显式 `false` 只阻止 success/recovery，仍允许结构化 auth/model/capacity/429/5xx 按原 scope 记失败。Chat streaming 保留既有推导合同。
- Pool fetch 返回后、任何 parser/policy/health/request-link/client write 前，按 composite lease 中所选 account 的不可变 credential 对 status/header/body 做精确字节替换，并删除陈旧长度、digest、validator 与 range metadata。`206 Partial Content` 在可能改写正文后无法继续保证 range 语义，因此先等待未消费 body cancel 收口，再返回稳定 `502 provider_pool_partial_content_unsupported`；不改成 `200`，也不隐式切换候选。credential 持久化明文只保存在受保护 raw `config.json`，运行时仅在进程私有 config/snapshot/lease 与单次 write-only 更新输入中使用；legacy response 不包装。
- 流式 redactor 使用自管 `ReadableStream` 传播 cancel/异常，并用 KMP 前缀状态只保留“仍可能在下一 chunk 组成完整 credential”的最长后缀。普通非匹配 SSE 字节立即输出；每个 attempt 选择不包含完整 key 或其首字节的 marker，clean/error EOF 的非空未完成前缀直接替换为该 marker，异常路径随后继续传播原错误；完整跨 chunk key 先按左到右非重叠规则替换，再删除替换边界新合成的完整 key。
- Cookie/Set-Cookie 过滤只在已取得 Pool lease 的四条响应路径启用，legacy 正向保留。HTTP base URL 与 listen/Origin 的 loopback 判断只接受字面 `127.0.0.0/8` IPv4、`::1` 和规范 localhost，不接受 `127.attacker.example` 或 `127.0.0.1.nip.io`。
- Responses affinity 隔离测试只在子进程输出明确的 `listen EACCES/EADDRINUSE` 时回收该子进程、重新选择动态非 `4610` 端口，最多尝试 5 次；配置、运行时或健康错误不进入重试，避免用宽泛重试隐藏真实故障。

### 防回归与验证

- `node .\test\test-responses-provider-affinity.mjs`
- `node .\test\test-provider-pool-model-routing.mjs`
- `node .\test\test-provider-pool-config-security.mjs`
- `node .\test\test-provider-pool-health-gateway.mjs`
- `node .\test\test-responses-provider-affinity.mjs`
- `node --check .\gateway.mjs`
- 测试覆盖 discovery waiter 热替换、inspect/bypass failed/incomplete health、短事件首 progress、marker/key 碰撞、短 ASCII key 的全部字节切分位置、逐字节与重复 credential、clean/error EOF 前缀、marker 边界重新合成、自重叠 key、陈旧 representation header、204/null body、Pool 206 fail-closed、普通/SSE/bypass/policy Cookie 边界和 legacy 正向保留；全部使用临时 raw config/state、假上游和动态非 `4610` 端口，不访问、停止或替换真实 gateway。

## 2026-08-15 PowerShell 复用迁移不能截断深层 raw config

### 现象

- `launch-ui.ps1` 把既有安装迁移到另一动态端口时，raw `config.json` 中 21 层以上、gateway 允许保留的 top-level future field 被写成 `System.Collections.Specialized.OrderedDictionary` 字符串，末端 sentinel 丢失。
- 浅层 provider pool、credential 和普通 future field 测试均可通过，因此只检查一两层未知字段无法发现该损坏。

### 根因与处理

- 复用路径用 `ConvertTo-Json -Depth 20 | ConvertFrom-Json` 克隆 raw config；canonical 比较、临时 runtime config 和公共 `Write-JsonFile` 也使用深度 20。端口变化触发写盘后，截断对象成为正式配置。
- raw config clone、canonical compare、临时 runtime snapshot 和 JSON 写回统一使用 PowerShell 支持的 `-Depth 100`。state payload 仍是已知浅层 schema，不扩大其合同。
- `test-launch-ui.mjs` 在成功复用迁移前写入 24 层 `future_top_level.next...sentinel`，迁移后要求完整嵌套严格相等、新端口落盘且隔离 gateway 健康。

### 防回归与验证

- `node .\test\test-launch-ui.mjs`
- `powershell -NoProfile -Command "$errors = $null; [System.Management.Automation.Language.Parser]::ParseFile((Resolve-Path '.\scripts\common.ps1'), [ref]$null, [ref]$errors) | Out-Null; if ($errors.Count) { $errors | ForEach-Object ToString; exit 1 }"`
- 测试使用临时 Codex config/state、假上游和两个动态非 `4610` 端口，不访问、停止或替换真实 gateway。

## 2026-08-15 Provider 调度、结构化快切与 SSE cleanup 必须共享真实提交边界

### 现象

- 25% recovery 的低权重 provider 被钳制成完整整数权重；失败 health reservation 会提前消费 SWRR credit；同 priority provider 固定先吃满数组首项；weighted affinity discovery 忽略 recovery factor 后，首候选会与下一次普通调度不一致。
- `max_entries=1` 时一次 `bindMany(old,new)` 可静默留下 2 条无 in-use binding；已有 new response ID 冲突时，逐 ID discovery commit 还会先写入 old ID，留下半提交 binding。省略 `state_scope_id` 的同 provider 账号又默认共享 provider namespace。
- provider 级 429 cooldown 的 half-open probe 再次收到同 provider/account 的 429 时，claim matcher 只接受 account scope，导致探针失败后仍停在 `HALF_OPEN`，没有立即重新进入 `COOLING`。
- HTTP 401、结构化 auth/model/capacity 和 HTTP 200 SSE `response.failed` 不会在零输出时直接切备用 provider；流中 `TypeError("terminated")` 被吞掉。bypass source read error 与 credential redaction error 传播前没有等待底层 cancel cleanup，可能在 physical connection 仍占用时提前释放 lease。

### 根因与处理

- 调度器把 effective weight 整数化，并在 composite reservation 前直接写真实 fairness state；priority 模式缺少 provider normalized load/稳定游标；discovery 没有复用健康、容量和 recovery-adjusted effective weight 候选。
- affinity 多 ID commit 没有在 mutation 前统一预检 identity conflict 与 unique targets 容量；API/UI 的账号缺省 scope 误用了 provider namespace。
- cooldown claim 的 provider scope 失败匹配漏掉同 provider runtime identity 的 account 级 429 目标。
- provider switch 只识别少量 HTTP status，SSE 在仍可撤回时已经提交客户端 headers；reader 异常分支提前返回，credential redaction 层又会截断 cancel 传播，导致底层 cancel promise 未形成 lease cleanup 屏障。
- 恢复权重改用 fixed-point SWRR proposal，只有成功 reservation 才 commit；priority 同 tier 使用 normalized least-load 与成功 grant 游标；weighted discovery 复用真实 dispatch candidates，并在 runtime credit 副本上 without replacement，不改写 fairness state。
- affinity discovery 使用 `bindManyAtomic()` 先完整预检所有 response ID，再在同一个同步 mutation 中写入 old/new ID；冲突或超容量整体 no-op。账号缺省 scope 使用 account ID。
- provider-scope cooldown claim 接受同 provider runtime identity 的 429 probe failure，使失败探针立即回到 `COOLING`。
- 无状态请求在 delivery 前统一识别结构化 HTTP/SSE/terminated 并使用独立 provider-switch budget；delivery 后只记 future health。所有主动 cancel 和 source read error 路径都等待底层 `reader.cancel()` 完成或最多 1000ms 的有界 cleanup 点后才释放 composite lease。

### 防回归与验证

- `node .\test\test-provider-pool-scheduler.mjs`
- `node .\test\test-provider-pool-health.mjs`
- `node .\test\test-provider-pool-affinity-runtime.mjs`
- `node .\test\test-provider-pool-config-security.mjs`
- `node .\test\test-provider-pool-model-routing.mjs`
- `node .\test\test-provider-pool-leases-lifecycle.mjs`
- `node .\test\test-responses-provider-affinity.mjs`
- `node .\test\test-provider-pool-management-ui.mjs`
- 所有 gateway/UI fixture 使用临时 raw config/state、假上游和动态非 `4610` 端口；不得用真实 `127.0.0.1:4610` 验证该链路。

## 2026-08-15 移动端固定主题按钮不得遮挡供应商池控件

### 现象

- `375x812` 视口下，左下角主题按钮覆盖“启用 Responses Affinity”整行。把该行滚到视口底部后，按钮与行的实测交叠面积为 `2698px²`。
- 原有移动端回归只检查页面横向溢出和供应商池左右边界，无法发现固定浮层与文档流控件的碰撞。

### 根因与处理

- 桌面主题按钮使用 `position: fixed`、左下偏移和较高 `z-index`；`720px` 以下的 media rule 只缩小尺寸和偏移，没有取消 fixed 定位。
- 移动端将主题按钮改为文档流内的 `position: static`，使用 `width: fit-content` 和水平居中 margin；桌面固定按钮保持不变。
- UI 回归把 Affinity 开关整行滚到 `375x812` 视口底部，要求目标行完整可见、主题按钮有有效布局矩形且交叠面积为 0。按钮滚到页面底部后还要保持可见并可完成 light/dark 切换。

### 防回归与验证

- `node .\test\test-provider-pool-management-ui.mjs`
- `node --check .\gateway.mjs`
- 测试和可见浏览器验收均使用临时 config/state、假上游和动态非 `4610` 端口，不访问、停止或替换真实 gateway。

## 2026-08-15 admission 队列必须封顶，public config 不能被安装器直接落盘

### 现象

- 旧合同允许无限 admission waiter，连接和轻量 request-link 仍可无界增长；当前产品合同要求默认最多 100 个 waiter，并允许在 `1..100` 内调低。
- 磁盘 `config.json` 缺失但 gateway 仍健康时，安装/启动脚本曾把 `/api/status` 返回的 public config 直接写回磁盘。provider-pool 启用后，这会丢失 raw credential，并把 loader 不接受的 `credential_configured/credential_preview` metadata 写入配置。

### 根因与处理

- “已接纳 waiter 没有 gateway timeout”不等于队列容量无限。现在达到配置上限后的第一个溢出请求在完整 body 读取、attempt 创建和 upstream fetch 前返回 `503 gateway_queue_full`；客户端断开、OS/代理中断和 shutdown 仍可终止已接纳 waiter。
- raw config 与 public projection 是不同合同。raw 文件存在时，安装器以完整 raw clone 为底，只覆盖自己负责的字段，保留 schema/revision、provider pool、credential 和未来字段。
- raw 文件缺失时，只在 PID、health、status、listen/upstream 和规范路径身份全部匹配后，通过 live config API 提交最新 `expected_revision`、完整 public pool 和每账号 `credential_ops: keep`。成功后重新读取磁盘 raw config 并验证 revision 精确 `+1`；任何冲突、非 2xx、身份不符或重读失败都 fail closed，public projection 绝不用于 stop/rollback 临时配置。

### 防回归与验证

- `node .\test\test-request-concurrency-queue.mjs`
- `node .\test\test-provider-pool-config-security.mjs`
- `node .\test\test-install-restore.mjs`
- `node .\test\test-launch-ui.mjs`
- `node .\test\test-launch-ui-unix.mjs`
- 所有测试使用临时 config/state、假上游和动态非 `4610` 端口；不得访问、停止或替换真实 gateway。

## 2026-08-14 外层并发不能复用 attempt 级活动计数

### 现象

- 上游 attempt 的 `active_proxy_request_count` 会在内部 retry wait 中归零，因此把它当作并发上限会让同一个外层请求等待重试时被后续请求绕过。
- 不限制排队长度后，若在读取完整正文后才排队，多个最高 `100MiB` 请求体会同时堆在 gateway 内存；若只保留最近 100 条 request-link，队列超过 100 时又会失去可观测性。

### 根因与处理

- 新增独立 `requestConcurrency` 状态，只管理普通代理外层请求的 active lease 与 FIFO waiter，不能与 attempt 指标、管理请求或主动探针混用。
- request-link 创建后、读取正文前 acquire；lease 覆盖 transport、错误策略、reasoning/续写与 retry wait。queued waiter 不读 body、不建 attempt；断开以 `client_disconnected` 零 attempt 收口并原位移除。
- 默认 `max_concurrent_requests_enabled=true`、`max_concurrent_requests=15`；管理 API 对 JSON boolean 与 `1..64` 安全整数严格校验，热更新会 drain。关闭开关表示不限并发，保留数值并立即 FIFO 排空 waiter；无限队列的连接/内存风险由产品选择明确接受。
- request-links 只裁剪 terminal history；queued/preparing/running 不淘汰。API 用 `queue_offset` / `queue_limit` 有界返回 queued 页，同时给出准确总数、位置和 omitted 数。shutdown 先以既有稳定 `503 gateway_shutting_down` 收口 queued waiter，再等待已获准请求。

### 防回归与验证

- `node .\test\test-request-concurrency-queue.mjs`
- `node .\test\test-request-links.mjs`
- `node --check .\gateway.mjs`
- 上述测试使用独立临时目录、假上游和动态端口；queue 测试显式拒绝 `4610`，通过临时 restore 状态驱动 graceful shutdown，不会访问、停止、重启或替换真实 `127.0.0.1:4610` gateway。

## 2026-08-14 管理页曾静默忽略观测存储配置

### 现象

- 向 `POST /__codex_retry_gateway/api/config` 提交 `observability` 后会返回 `200`，但模式、批量条数、大小和等待时间仍保持原值；日志阈值即使写进配置，也不会热更新当前 `WriteStream`。

### 根因与处理

- `buildEditableConfig()` 原先只合并规则、重试和探针字段，遗漏 `observability`，导致未知 payload 被顶层扩展保留时静默丢弃。
- 启动加载需要兼容手工旧配置的回退逻辑，管理 API 则新增独立严格校验：非法类型、越界值、未知字段和日志容量冲突都会返回 `400 invalid_config`，不会替换当前 runtime 配置。
- 保存成功后会按新模式重新安排 analytics / 拦截错误定时器；切到 audit 时先合并已有 `intercept-errors.json`，再刷出内存记录。日志批处理阈值改为可热更新，已有待写日志会按新大小或新等待时间重新安排。
- audit 切换读取旧 `intercept-errors.json` 时不能在 `await` 前冻结内存数组：切换窗口内仍可能进来新的拦截记录。读盘完成后必须以**当前**内存记录覆盖同 attempt 的旧快照并统一发布，否则新记录会被历史快照覆盖丢失。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- `node .\test\test-observability-management-ui.mjs`
- 前者覆盖配置 API、lightweight -> audit 的已有 analytics / 拦截错误落盘、切换读盘窗口内新拦截记录不丢失、非法阈值 `400 invalid_config` 和日志批处理；后者覆盖真实管理页表单与单位换算保存。两者都使用隔离动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

## 2026-08-13 观测批量落盘关闭过早会丢失半上传请求的最后样本

### 现象

- audit 模式下，恢复/关闭恰好发生在客户端只上传了一半请求体时，若先关闭 HTTP server，正在读取请求体的 handler 可能被底层连接提前断开；请求无法完成，最后一个 analytics 样本也无法在退出前刷盘。

### 根因与处理

- 原先关闭顺序先执行 `server.close()`，再等待或刷观测数据；`server.close()` 不适合作为“停止接收新请求但保留所有已进入 handler 请求”的 drain 原语。
- `proxyRequest()` 从进入 gateway 到 handler 返回全程维护 `runtime.inflight_request_count`。关闭开始先设 `shutting_down=true`，新请求稳定返回 `503 gateway_shutting_down`；随后最多等待现有 in-flight 请求完成，刷 audit 队列与日志，最后才关闭 server。
- 半上传回归不再依赖固定 `80ms`。测试轮询 request-links 中同一新请求的 `preparing + attempt_count=0`，确认它已经计入 in-flight 且仍在读取 body 后才 POST restore。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- 覆盖请求体半上传、restore、请求最终 `200`、退出前 audit analytics 文件存在及样本未丢失；使用临时状态目录、假上游和动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

## 2026-08-11 降智拦截与错误重试拦截统计拆分

### 现象

- 管理页“实际拦截”同时累计 reasoning 规则、六组错误重试策略、响应超时和流式检查上限；错误策略重试频繁时，流式实际拦截可能明显高于当前规则命中，无法单独判断降智规则处理量。

### 根因与处理

- `recordBlockedResponse()` 只有聚合计数和流式维度，没有记录拦截来源；reasoning 内部重试、错误策略重试/502、timeout 与检查上限都写入同一组 `blocked_*`。
- 保留原 `blocked_response_count / blocked_streaming_count / blocked_non_streaming_count` 作为兼容聚合，并新增 `reasoning_blocked_*` 与 `error_retry_blocked_*` 两组来源计数；所有调用点显式传入 `reasoning`、`error_retry`、`timeout` 或 `inspection_limit`。
- 管理页“降智拦截总数/占比”和流式/非流式降智卡片只读取 `reasoning_blocked_*`；新增“流式重试拦截 / 非流式重试拦截”卡片只读取 `error_retry_blocked_*`。transport `fetch failed` 没有上游响应，继续不计为响应拦截。

### 防回归与验证

- `test/test-upstream-error-policy.mjs` 先在旧混合卡片和缺失来源字段上失败，再用相互冲突的聚合/子计数执行内嵌 `fillMetrics()`，确保页面不回退到混合口径。
- 隔离动态端口分别触发一次非流式 503 策略重试和一次非流式 reasoning 516 拦截，断言两组计数各自只增加一次；回归命令：`node .\test\test-upstream-error-policy.mjs`。
- 不访问、重启或替换真实 `127.0.0.1:4610`。

## 2026-08-11 Windows 根入口在 state 丢失后无法启动和关闭

### 现象

- gateway 进程健康、PID 与 `health.process_id` 一致、Codex provider 仍指向本地 gateway，但 `state.json` 丢失时，`start.cmd` 报 `no matching install state can supply original_base_url`。
- 同一状态下 `stop.cmd` 报 `Install state file was not found`，既不能恢复 Codex 配置，也不能完成一键关闭。
- 旧隔离测试只覆盖 state 正常存在的安装/恢复闭环，因此之前的 PASS 不能证明这个真实状态可用。

### 根因与处理

- 直接转发 `launch-ui.ps1` 会把缺 state 误判成首次 install；直接转发 `restore-codex-config.ps1` 则在 stop 前强制读取 state，两个入口都没有中间态恢复能力。
- 新建 `scripts\one-click-gateway.ps1` 作为唯一根控制器，`start.cmd` / `stop.cmd` 分别固定传入 `-Action Start|Stop`，再由控制器委托现有 launch/restore 核心。
- 只在 state 文件完全不存在、Codex 当前 provider 精确指向磁盘 gateway URL、磁盘 upstream 有效、最新同 provider 备份的 upstream 一致时重建标准 11 字段 state。
- 存活 PID 必须通过 health 身份；PID 文件丢失时还必须同时通过 health、status、runtime config 和 config/state/log 规范路径绑定，才写回 PID。任一证据不一致都保持 fail-closed，不猜恢复点、不停止未验证进程。

### 防回归与验证

- `node .\test\test-root-gateway-control.mjs` 先在删除 state 后稳定复现 start 错误，再在删除 state 和 PID 后稳定复现 stop 留下监听进程；修复后完整通过。
- 正向断言覆盖 start 恢复 state 且复用原 PID、stop 从 runtime 找回 PID、从精确备份恢复配置并关闭端口；反向断言覆盖错误 live PID 和错误 provider/upstream 备份均拒绝且不写 state、不停止健康实例。
- 根入口专项与 `node .\scripts\test-launch-ui.mjs` 通过；PowerShell 7 与 Windows PowerShell 5.1 AST 通过。并行 UI WIP 曾让 `test/test-install-restore.mjs:857` 继续断言旧文案“实际拦截总数”；断言更新为降智与重试两组共六个独立统计标签后，`node .\scripts\test-install-restore.mjs` 再次通过。所有行为测试均使用临时 Codex 配置、临时状态目录、假上游和动态端口，未访问、重启或替换正在使用的 `127.0.0.1:4610`。

## 2026-08-15 Windows 根关闭入口未完整转发参数且无法清理坏 PID

### 现象

- `stop.cmd -Quiet` 由 CMD 原样转发后，根控制器未声明 `Quiet`，PowerShell 报 `NamedParameterNotFound`。
- 正常 `state.json` 存在但 `gateway.pid` 为非数字时，`stop-gateway.ps1` 直接转换为 `[int]` 并抛出；Node 侧 `parseInt()` 还会把带垃圾后缀的活 PID 误当成数字后进入身份校验。PID 文件缺失或为空时的 `exit` 还会中断调用它的恢复脚本，导致备份无法复制回 Codex 配置。

### 根因与处理

- 根控制器与恢复脚本遗漏了根 stop 的 `Quiet` 参数，和 README / build 中的参数表不一致。
- PowerShell 的强制整数转换、Node 的前缀解析都没有遵循“无效 PID 只清理文件、绝不猜测或终止进程”的生命周期合同；子脚本的 `exit` 不适合作为 restore 调用链中的早退。
- `one-click-gateway.ps1` 现显式接收并传递 `Quiet`；restore 在 quiet 模式下不输出恢复摘要。PowerShell 改用 `Int32.TryParse`，Node 改用完整十进制整数校验，二者都拒绝非正或超出 Int32 的 PID，清理文件后继续或返回调用方完成恢复。

### 防回归与验证

- `node .\test\test-root-gateway-control.mjs`
- 用临时配置、状态目录和动态端口覆盖 root `stop.cmd -Quiet`、PowerShell 非数字 PID 的 quiet 恢复、缺失 PID 的普通恢复输出、Node 带垃圾后缀的活 PID 清理、配置/状态/PID 清理；不访问、停止或重启真实 `127.0.0.1:4610`。

## 2026-08-10 错误重试策略开关被撑成圆形

### 现象

- 六组错误重试策略开关显示为 `38x38px` 的圆形，白色滑块偏上，不能呈现预期的横向胶囊轨道。

### 根因与处理

- 开关位于 `.compact-config-field` 内，通用数字输入规则的 `min-height: 38px` 同时作用到 checkbox；开关专属规则虽然声明 `height: 22px`，但未覆盖最小高度。
- 在 `.retry-policy-switch input[type="checkbox"]` 中显式设置 `min-height: 22px`，保留 `38x22px`、`border-radius: 999px` 和现有滑块位移，不改变配置或重试行为。

### 防回归与验证

- `node .\test\test-upstream-error-policy.mjs` 先在旧样式上按预期失败，修复后使用动态端口通过；测试锁定开关专属规则的 `min-height: 22px`。
- `node --check .\gateway.mjs` 与 `node --check .\test\test-upstream-error-policy.mjs` 通过。
- 隔离 gateway 的可见浏览器实测六个开关均为 `38x22px`，开启态滑块居中，页面无可见错误，console warning/error 为 0，管理页请求均为 2xx；未重启或替换实际运行在 `127.0.0.1:4610` 的 gateway。

## 2026-08-10 管理页拦截规则卡片在桌面双栏下内容越界

### 现象

- 页面进入 `900px` 以上双栏布局后，右侧“拦截规则”卡片内的策略摘要、分组边框和表单控件越过卡片右边界。
- `1418px` 视口实测规则卡片 `clientWidth=460`、`scrollWidth=524`，策略摘要右侧越过内容边界约 `86px`；整页未产生横向滚动，因此问题容易被卡片外层隐藏。

### 根因

- 右侧规则卡在最大 shell 下只有约 `462px`，扣除卡片和分组 padding 后，错误重试行约有 `390px` 可用宽度。
- `.retry-policy-row` 却固定要求 `180px + 128px + 148px` 三列和两个 `10px` gap，最小需要 `476px`；它直到视口小于等于 `720px` 才折为单列，与外层 `900px` 双栏断点冲突。
- 后代 grid 的显式正最小宽度会扩大表单的 min-content，连带前面的策略摘要一起被撑出；只加裁切或横向滚动会掩盖问题并降低表单可用性。

### 处理

- 规则卡片和表单增加 `min-width: 0` 收缩边界，策略摘要允许长标识符断行。
- 每组错误策略改为“开关独占首行、重试次数与重试间隔使用两个 `minmax(0, 1fr)` 等宽列”；`720px` 以下继续沿用单列布局。
- 不改变顶层状态卡/规则卡双栏比例，不修改配置、保存或重试语义。

### 防回归与验证

- `test/test-upstream-error-policy.mjs` 先在旧三列样式上按预期失败，再锁定两列可收缩轨道、首个字段跨整行、表单收缩边界、摘要长词断行和 `720px` 单列回退；回归命令：`node .\test\test-upstream-error-policy.mjs`。
- 隔离动态端口的可见浏览器在 `899/900/1080/1418/375px` 视口核验：document、规则卡、表单、摘要和六组策略行均满足 `scrollWidth === clientWidth`，所有子字段位于行边界内；`900px` 下两个数字字段各约 `146px`，console warning/error 为 0。
- 未重启、替换或修改实际运行在 `127.0.0.1:4610` 的 gateway；可见浏览器的深层网络事件读取被本地 URL 安全策略拒绝，不能把本轮描述为完整 request 级浏览器验收。

## 2026-08-08 静态审计：管理面安全边界与文档真源漂移

### 现象

- README 指向的“项目真源”仍引用旧机器绝对路径、旧源码行号和早期默认行为，包括固定 token 列表、命中即 502、流式默认 strict、主动探针只覆盖 5.4/5.5。
- 管理 UI/API 的当前部署前提没有完整写入用户文档：接口无认证、授权、Origin/CSRF 校验或 CSP，`listen_host` 又允许非 loopback。
- `renderSuspiciousSamples()` 与 `renderProbeSamples()` 把多个请求/上游可控模型、路径、指纹字段直接拼进 `innerHTML`。
- 历史导入允许受信任调用方提供 `source_paths`；export/import 没有完整 active job 并发配额；restore 的 copy、删 state/PID 和自关闭不是原子事务。

### 根因

- `gateway.mjs` 同时承载代理、管理 API、持久化、主动探针和内嵌 UI，跨层契约长期散落在 README、build、历史 plans/specs 与测试中。
- 文档把“历史验证”“YAML trigger”“GitHub 远端状态”和“当前运行态”混在一起，源码插入后绝对行号持续漂移。
- loopback 被当成了完整安全控制，但浏览器跨源写请求、DOM sink 和非 loopback 配置仍是独立风险。

### 当前处理

- 重写 `docs/superpowers/specs/2026-06-28-project-source-of-truth.md`，以 commit、相对路径和符号为事实锚点。
- 补充 `.trellis/spec/backend/` 的代理、管理 API、生命周期契约，以及 `.trellis/spec/frontend/` 的管理台数据流/DOM 安全契约。
- README/build 明确两类重试预算、管理面只限可信 loopback、202 仅表示 accepted、当前 workflow 文件与远端状态的区别。
- 早期 `err.md` 条目仍作为带日期的历史证据保留，不把旧默认值批量改写成当前行为。

### 未修复风险

本次只更新 spec/docs，没有修改产品实现。以下仍是当前代码风险：

1. 非 loopback、端口映射、反向代理、隧道或远程转发会暴露无认证管理控制面。
2. 即使 loopback，服务端不校验 Origin/CSRF；跨源 `text/plain` JSON POST 可能执行 config、probe 或 restore。
3. 两处 raw `innerHTML` sink 可接收请求/上游派生数据，且页面没有 CSP。
4. `source_paths`、超长导出日期和并发后台 job 可能造成信息暴露或资源消耗。
5. restore 在部分 I/O 失败时可能留下已恢复 Codex 配置与旧 state/PID 的中间态。

### 验证与边界

- 静态核对 `gateway.mjs`、`scripts/**`、现有 E2E、`config.example.json` 和 `.github/workflows/macos-smoke.yml`。
- 2026-08-08 GitHub API 显示上游 workflow 为 `disabled_manually`；当前 fork 返回已注册 workflow 数为 0；YAML 本身仍声明 push/PR 且没有 `workflow_dispatch`。
- 本轮没有启动真实 `127.0.0.1:4610`，没有运行 E2E，没有做真实浏览器 CSRF/XSS 复现，也没有读取真实 Codex 配置。
- 后续修复必须在根 `test/` 增加 hostile model/fingerprint、Origin/text-plain POST、非 loopback、source_paths、job 配额和 restore 部分失败测试。

## 2026-07-06 Responses 流式安全续写不能透出截断轮输出

### 现象

- `stream_action=continuation_recovery` 命中 516 / 1034 / 518*n-2 后，真实用户反馈续写结果会出现输出不完整或语义断裂。
- 本机 analytics 元数据显示，大量 `continuation_recovery` 样本在命中轮已经观察到 `has_output_text=true` / `has_final_answer=true`，说明命中轮可能已经吐出 tentative final / message / tool / reasoning 片段。
- 经过后续安全复盘，命中轮的 visible output、tool call、message、reasoning item 和 `encrypted_content` 都不能当成确定输出；不能为了“补全前半段”把命中轮片段拼接给客户端。

### 根因

- 续写恢复的目标不是保留命中轮片段，而是在命中当前规则后丢弃不可信轮，基于原始 input 发起安全续写。
- 旧讨论中“把前面非终止 SSE 片段带到最终响应”的思路会把降智/截断轮内容混入最终 envelope，导致同一个下游 SSE 混用不同 `response.id` / `model`，且可能透出 tentative tool / final / reasoning。
- 因此正确修复是：命中轮只作为触发信号；中间轮只计入观测和拦截统计，不进入客户端输出，也不进入下一轮续写上下文。
- 如果简单回退 `internal_retry`，会把“续写恢复”偷换成“重新生成”，不符合 `continuation_recovery` 的产品语义。

### 处理

- 为 Responses 流式续写增加安全语义折叠策略：
  - 命中续写前，不保留命中轮 lifecycle；reasoning item / message / final answer / function call / tool call 都视为 tentative output。
  - 截断轮所有可见/可执行输出命中后丢弃，不透给客户端，也不进入下一轮续写上下文。
  - 丢弃中间轮 `response.created` / `response.in_progress` / `response.completed` / `response.failed` / `response.incomplete` / `[DONE]`。
  - 最终干净轮返回时，保留最终轮自带 lifecycle、输出、`response.completed` 与 `[DONE]`。
  - 不混用命中轮与最终轮的 `response.id` / `model`，避免一个下游 SSE envelope 身份不一致。
- 续写请求删除 `previous_response_id`，只显式 replay 原始 input 并追加 `phase=commentary` 标记；默认不自动请求 `reasoning.encrypted_content`；原始 input 中的 reasoning item / `encrypted_content` 会在续写 replay 前过滤；请求摘要对畸形 JSON 也按敏感文本 fail-closed 脱敏；命中轮 encrypted reasoning item 不 replay 到下一轮，也不再作为继续安全续写的必要门槛。
- Responses 流式续写安全模式继续复用 `stripEncryptedContentFromSseBody()`，即使原请求显式 include `reasoning.encrypted_content` 且本轮未命中，最终透传响应也不向客户端暴露 `encrypted_content`；畸形 SSE / JSON fallback 中疑似敏感片段会被 redacted。
- 不改变拦截规则、不改变 `guard_retry_attempts` 语义、不把续写恢复降级成普通内部重试。

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `续写恢复第二轮请求应删除 previous_response_id，续写状态由显式 input replay 承载`
  - 语义 fold 断言覆盖：截断轮 `fold-part-a` 不应透出，截断轮 `function_call` / `call_test_1` / tool arguments 不应透出，最终干净轮 `fold-part-b` 与 `[DONE]` 必须保留。
  - 多 agent 审查补充红测：`516 -> 1034 -> 128` 中，516 / 1034 连续命中都继续安全续写；第 2 / 3 次续写请求都只能基于原始 input 追加 1 个 commentary marker；最终 SSE 的 `response.created` / `response.in_progress` / `response.completed` 必须全部来自最终干净轮；也不应透出 mixed `response.output_snapshot` 夹带的 `snapshot-tentative-final`。另补 `516 -> 1034 -> 18` 耗尽用例，确认次数耗尽后仍命中返回 `502` 且不透出中间轮 SSE。
- 修复后：
  - `node --check .\gateway.mjs`
  - `node --check .\scripts\test-gateway-e2e.mjs`
  - `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-06 Responses 流式安全续写的 encrypted_content 脱敏边界

### 现象

- 多 agent 复审发现多个隐私边界：
  - `stream:true` 请求如果上游返回 `text/plain` / 非 JSON / 非 SSE，响应体没有 `data:` 行时会绕过 SSE JSON 脱敏，可能把 `encrypted_content` 原样透给客户端。
  - 畸形 JSON 请求体如果 `encrypted_content` 的值是对象、数组或未加引号值，原文本脱敏只替换字段名，可能把敏感值落入 `request_payload_excerpt`，并随 JSON / CSV 导出。
  - 畸形 JSON 请求体如果把 key 写成 `\u0065ncrypted_content` 这类 escaped-letter 形式，旧归一化只能识别 `\u005f`，会把 key 和敏感值一起落盘。
  - SSE block 有合法 `data:` 行时，旧逻辑只清理 data payload，`event:` / `id:` / comment 这类 non-data 行如果带 `encrypted_content=...` 会原样透传。
  - 历史 day file、同步导出、后台导出下载都应在出口再做一次脱敏，不能假设早期样本一定已经干净。

### 根因

- `stripEncryptedContentFromSseBody()` 对无 `data:` 的普通文本块直接返回原文；有 `data:` 行时也只清理 data payload，没有处理 non-data metadata 行。
- `redactEncryptedContentText()` 之前主要覆盖 `encrypted_content: "字符串"`，对畸形对象 / 数组值无法确定边界，也没有处理 `encrypted_content=...` 这类 KV 形式。
- `normalizeEscapedEncryptedContentKey()` 只把 `\u005f` 归一化为 `_`，不能识别 `\u0065ncrypted_content` 这类 escaped-letter key。
- `clonePlainSample()` 没有对 `request_payload_excerpt` 做出口二次脱敏，历史脏样本可能继续进入 JSON / CSV / 后台导出 / 日文件。

### 处理

- 文本脱敏改为扫描 `encrypted_content:` 后的值边界：字符串、对象、数组、未加引号值都会整体替换为 `"redacted_sensitive_content":true`。
- escaped ASCII unicode 归一化从只处理 `\u005f` 扩展为处理 `\u00xx` 级别的 ASCII key 片段；无敏感命中时保留原文，避免无关请求摘要被改写。
- `encrypted_content=...` 这类 KV 形式会把 key 和 value 一起替换为 `redacted_sensitive_content=true`。
- `stripEncryptedContentFromSseBody()` 遇到无 `data:` 但疑似包含 `encrypted_content` 的文本块时，也走同一文本脱敏路径；有 `data:` 行时，non-data 行也逐行脱敏。
- `clonePlainSample()` 对 `request_payload_excerpt` 做出口二次脱敏，覆盖内存样本、日文件 flush、同步 JSON / CSV 导出和后台导出下载。
- E2E 补充：
  - 畸形请求体中对象 / 数组 / 未加引号值 / escaped-letter key 不落 `request_payload_excerpt`，也不进入 JSON / CSV / 后台导出 / 日文件。
  - 同步 JSON / CSV、后台导出下载和日文件都同时断言“样本定位 key 仍存在”与“`encrypted_content` 字段名、escaped key、敏感值均不存在”，避免用空导出或过滤样本伪通过。
  - 后台导出测试使用覆盖当前日期的动态大范围日期段，仍触发后台任务，但不再固定在历史月份导致空测。
  - `stream:true` + `text/plain` fallback 不向客户端暴露 `encrypted_content` 或敏感值。
  - SSE metadata non-data 行不向客户端暴露 `encrypted_content` 或敏感值。

### 验证

- 红测先失败在：`对象/数组值畸形 JSON 请求摘要不应落盘 encrypted_content 字段或值`。
- 多 agent 复审补充红测后，先失败在：`escaped-letter key 畸形 JSON 请求摘要不应落盘 encrypted_content 字段或值`。
- 修复 escaped-letter 后继续失败在：`stream:true SSE metadata 行不应向客户端暴露 encrypted_content`，证明 KV value 仍会泄漏。
- reviewer 复审后又发现后台导出下载原测试固定 `2026-01-01..2026-03-15`，当前日期样本不会进入该范围，属于空测；已改成覆盖当前日期的动态 40 天范围，并断言导出样本数组包含畸形样本 key。
- 修复后通过：
  - `node --check .\gateway.mjs`
  - `node --check .\scripts\test-gateway-e2e.mjs`
  - `node .\scripts\test-gateway-e2e.mjs`
## 2026-07-02 reasoning 分桶表不应把 count=1 的 token 显示成“高频 token”

### 现象

- reasoning 行为统计里的三张分桶表：
  - 按模型家族
  - 按思考等级
  - 模型家族 × 思考等级
- 右侧原“高频 token”列会显示类似：
  - `0 x4, 516 x2, 8 x1`
- 当分桶样本较多且 reasoning token 分散时，`x1` 这类低频值被展示成“高频 token”，用户会误以为该列是完整、可靠的高频分布。

### 根因

- 后端 `summarizeGroupedSamples()` 固定取分桶内 `topReasoningTokensForSamples(samples, 3)`。
- 该逻辑只是 Top 3 摘要，不等于真正高频。
- 前端 `formatReasoningTokens()` 也没有过滤 `count=1`，导致低频 token 被画进“高频 token”列。

### 处理

- 分桶表改为展示“重复 token”：
  - 后端只返回分桶内出现次数大于 `1` 的 reasoning token。
  - 前端再次过滤 `count<=1`，兼容旧数据或旧缓存。
  - 没有重复 token 时显示 `无重复 token`。
- 全局“高频 token 排行”不变，因为它是独立的全局排行榜。

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `reasoning 模型家族聚合表不应把 count=1 的低频 token 显示为高频 token`
- 修复后：
  - `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-02 Issue #11：上游 Selected model is at capacity 应在网关内重试

### 现象

- 上游返回：
  - `Selected model is at capacity. Please try a different model.`
- 旧行为会把该错误直接透传给 Codex。
- 用户期望这类 capacity 响应由 gateway 内部吞掉并重试，减少会话被上游临时容量波动打断。
- 同时该能力必须能开关，避免策略效果不好时无法回退。

### 根因

- 旧的 `guard_retry_attempts` 只服务于“命中本地拦截规则”的响应。
- 上游真实 HTTP 错误此前按保守策略全部透传，避免误吞普通 `429` / `502`。
- Issue #11 的 capacity 文案是更窄的上游容量错误特征，可以单独处理，但不能泛化成“所有 429 都重试”。

### 处理

- 新增配置：
  - `retry_upstream_capacity_errors`
  - 默认 `true`
  - 管理页可开关，保存后热生效
- 开启后，仅当上游错误响应包含：
  - `Selected model is at capacity. Please try a different model.`
  - 且 HTTP 状态为错误状态时，才触发内部重试。
- capacity 内部重试与本地规则内部重试共用 `guard_retry_attempts`：
  - `0` 表示不重试，直接透传或按现有规则返回
  - 大于 `0` 时吞掉本次 capacity 响应并重新请求上游
- 普通 `429` / `502` 不匹配该文案时仍原样透传。
- 这类被吞掉的 capacity 响应会落 reasoning analytics 样本：
  - `final_action=upstream_capacity_internal_retry`
  - `blocked_by_gateway=true`
  - `matched_current_rule=false`

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `retry_upstream_capacity_errors 默认应为 true`
- 修复后：
  - `node --check .\gateway.mjs`
  - `node --check .\scripts\admin-lib.mjs`
  - `node --check .\scripts\test-gateway-e2e.mjs`
  - `node --check .\scripts\test-install-restore.mjs`
  - `node .\scripts\test-gateway-e2e.mjs`
  - `node .\scripts\test-install-restore.mjs`

## 2026-07-02 final answer only 模式不能拦截 Codex 上下文压缩请求

### 现象

- `final_answer_only_high_xhigh` 模式下，Codex 压缩上下文时可能收到 `reasoning_tokens=0` 或缺失 usage 导致 `reasoning_tokens=null`。
- 压缩响应结构可能接近 `final answer only + commentary not observed`。
- 如果按普通 high/xhigh final answer only 响应拦截，会连续返回本地拦截状态，导致上下文压缩失败。

### 根因

- 旧规则只区分 `reasoning.effort` 和响应结构，没有区分“普通回答请求”和“Codex 上下文维护请求”。
- 本机真实 analytics 样本显示 Codex 压缩链路带有请求头：
  - `x-codex-beta-features: remote_compaction_v2`
- 该请求头足以作为请求侧特征；不能把 `reasoning_tokens=0/null` 全局放行，否则会削弱 high/xhigh final answer only 的正常拦截价值。

### 处理

- 新增请求类型识别：
  - `remote_compaction_v2` / `remote_compaction` / `context_compaction` -> `request_kind=context_compaction`
- `context_compaction` 样本不参与当前拦截规则命中：
  - 不计入 `matched_current_rule`
  - 不计入 `blocked_by_gateway`
  - 不触发 `guard_retry_attempts` 内部重试
- 样本仍完整落盘和导出：
  - `request_kind`
  - `intercept_exempt_reason=context_compaction`
  - `reasoning_tokens=0/null`
  - `final_answer_only`

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `remote_compaction_v2 reasoning_tokens=0 不应被 final only 模式拦截: 502`
- 修复后：
  - `node --check .\gateway.mjs`
  - `node --check .\scripts\test-gateway-e2e.mjs`
  - `node .\scripts\test-gateway-e2e.mjs`

### 后续修正

- `x-codex-beta-features: remote_compaction_v2` 只是 Codex Desktop 的 beta feature 标记，不足以证明当前请求正在做上下文压缩。
- 真实样本显示普通 `request_kind=turn` 也会带 `remote_compaction_v2`，如果把该头直接识别成 `context_compaction`，会导致普通回答里的 `reasoning_tokens=516` 被错误豁免，既不命中规则，也不会触发 `guard_retry_attempts` 内部重试。
- 新口径：
  - 只有显式 `context_compaction` 信号才标记 `request_kind=context_compaction`
  - 只有 `context_compaction + reasoning_tokens=0` 才写 `intercept_exempt_reason=context_compaction`
  - `null`、`18`、`516/1034/1552` 等其它值不走压缩豁免，仍按当前拦截规则处理

## 2026-07-02 final answer only 实验规则普通 0 误伤风险过高

### 现象

- 用户反馈 `final_answer_only_high_xhigh` 可能出现“要么大量拦截，要么几乎不拦截”的极端表现。
- 本机样本显示普通 high/xhigh 请求里也会出现 `final_answer_only=true + reasoning_tokens=0`。
- 当前没有足够公开证据证明普通 `reasoning_tokens=0` 一定等价于降智；把 0 纳入实验硬拦截会明显提高误伤风险。

### 根因

- 旧实验规则只要求：
  - `reasoning.effort=high/xhigh`
  - `final_answer_only=true`
  - 未观察到 commentary / tool call / reasoning item
- 该规则没有区分 `reasoning_tokens=0` 与 `reasoning_tokens=null/非 0`。
- `reasoning_tokens=0` 在压缩和普通 turn 中都可能出现，单独作为硬拦截依据证据不足。

### 处理

- `final_answer_only_high_xhigh` 规则排除普通 `reasoning_tokens=0`：
  - 普通 `0 + final_answer_only + high/xhigh` 只观察落盘，不触发该实验规则。
  - `null/缺失 + final_answer_only + high/xhigh` 仍可命中。
  - 非 0 `reasoning_tokens + final_answer_only + high/xhigh` 仍可命中。
- 既有 `context_compaction + reasoning_tokens=0` 压缩豁免保持不变。
- `reasoning_tokens` 主规则不变，516/1034/1552 仍按默认主规则处理。

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `普通 high final answer only reasoning_tokens=0 应放行观察: 502`
- 修复后：
  - `node --check .\gateway.mjs`
  - `node --check .\scripts\test-gateway-e2e.mjs`
  - `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-01 新增 final answer only 规则样本后，模型家族精确统计需要同步

### 现象

- 为 `final_answer_only_high_xhigh` 增加高思考拦截用例后，`node .\scripts\test-gateway-e2e.mjs` 失败：
  - `gpt-5.5 家族 total_checked 统计不正确`
- 失败发生在 `model_insights.family_breakdown` 精确计数断言。

### 根因

- 新增的 high/xhigh final answer only 请求不仅验证拦截规则，也会进入既有模型一致性统计。
- 这些请求的上游声明模型与请求模型一致，因此会同时增加 `total_checked` 与 `matched`。
- 旧断言使用精确数值，不会自动吸收新增样本。

### 处理

- 保留精确断言，不改成宽松 `>=`。
- 将 `gpt-5.5` 家族统计同步到新增样本后的真实口径：
  - `total_checked = 13`
  - `matched = 12`
  - `match_ratio = 12 / 13`
- 断言失败信息补充实际值，避免后续靠猜测调整。

### 验证

- `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-01 reasoning 特征分析新增 helper 时不要复用既有通用函数名

### 现象

- 为 `/api/analytics/reasoning/analyze` 增加分析 Profile 解析时，新增了一个本地 helper：
  - `normalizeStringList`
- `node --check .\gateway.mjs` 直接失败：
  - `SyntaxError: Identifier 'normalizeStringList' has already been declared`

### 根因

- `gateway.mjs` 早已有全局 `normalizeStringList(values, fallback)`，用于配置归一化。
- 新增分析模块又声明了同名函数，ESM 顶层作用域不允许重复声明。

### 处理

- 将分析模块私有 helper 改名为：
  - `normalizeAnalysisStringList`
- 所有分析 Profile 和过滤条件解析统一使用新名字，避免影响旧配置归一化逻辑。

### 验证

- `node --check .\gateway.mjs`
- `node --check .\scripts\test-gateway-e2e.mjs`
- `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-01 历史导入分析指定 source_paths 时不能再混入默认真实大库

### 现象

- 新增历史导入分析后，E2E 使用临时 SQLite 小库触发 `/api/analytics/imports/run`。
- 任务进度停在 `processed_sources=2/4`，已经完成测试用 CC Switch 和 Codex logs 小库，但又继续扫描默认 `%USERPROFILE%\.codex\logs_2.sqlite` 等真实大库。
- 这会让测试变慢，也会在用户只想分段导入时误扫 1GB / 2GB 级历史库。

### 根因

- `buildHistoricalImportSources()` 对每个数据源都使用“请求路径或默认路径”的写法。
- 只要某个可选 alt 路径没传，就会自动补默认真实路径。
- 这与“传入 `source_paths` 就只分析指定源”的分段导入语义冲突。

### 处理

- 增加 `hasRequestedSources = Object.keys(source_paths).length > 0`。
- 当请求体传入任意 `source_paths` 时，只收集显式指定的数据源，不再混入默认真实大库。
- 不传 `source_paths` 时，才自动发现本机默认 CC Switch、Codex logs 和 Codex sessions。

### 验证

- `node --check .\gateway.mjs`
- `node --check .\scripts\test-gateway-e2e.mjs`
- `node .\scripts\test-gateway-e2e.mjs`

## 2026-07-01 reasoning 大范围导出不应 31 天硬拒绝，应后台分段导出

### 现象

- 第一版大范围保护把 `31` 天以上 JSON / CSV 导出做成 HTTP `413` 拒绝。
- 用户明确要求大范围导出可以分段慢慢导出，要有进度条和提醒，但不能影响正常代理工作。
- 如果继续用 `413`，后续 60 天、90 天复盘都要人工拆日期，容易漏数据，也不符合“大盘离线分析”的使用方式。

### 根因

- 之前只实现了“防止 UI 卡死”的保护，没有补后台任务通道。
- 同步导出适合短时间段，但长时间段应该从交互请求里拆出去。

### 处理

- 保留 `31` 天以内同步 JSON / CSV 导出。
- `32` 天及以上改为返回 HTTP `202`，并创建后台导出任务：
  - 返回 `export_job.job_id`
  - 返回 `progress.total_days / processed_days / percent`
  - 后台按本地日期逐日读取 analytics 日文件和内存缓冲
  - 每处理一天后让出事件循环，避免长循环占住代理主链路
  - 完成后写入 `<state_root>/analytics/exports/<job_id>/reasoning-export.json|csv`
  - 新增任务状态接口和下载接口
- 管理页导出按钮改为先创建任务，再轮询进度；页面显示“可以继续正常使用 gateway”的提醒，完成后展示下载链接。

### 验证

- `node --check .\gateway.mjs`
- `git diff --check`
- `node .\scripts\test-gateway-e2e.mjs`

### 边界

- 后台任务状态当前保存在 gateway 进程内存中，进程重启后任务状态不会恢复。
- 当前不引入数据库，不打 zip；后续再补每日 rollup、明细索引和压缩包导出。
- 没有重启当前本机 `127.0.0.1:4610` 工作路由。

## 2026-07-01 reasoning analytics 缺少机器可判定激活信号，且大范围查询可能无边界深解析

### 现象

- 补完 reasoning analytics 后，文档要求用硬信号判断新进程是否真正激活。
- 但 E2E 新增断言后首先失败：
  - `status reasoning_behavior 缺少 schema_version=2`
- 这说明状态接口虽然返回了 `reasoning_behavior` 聚合数据，但缺少机器可判定字段。
- 同时，`date_from/date_to` 时间段接口和导出接口会直接读取命中范围内的日文件；如果时间段很大，后续有被大量日文件拖慢的风险。

### 根因

- `buildReasoningBehaviorSnapshotFromSamples()` 只返回业务统计，没有返回 analytics schema 和 ready 状态。
- `buildReasoningBehaviorRuntimeSnapshot()` 也没有追加运行期元信息，例如：
  - `analytics_started_at`
  - `analytics_state_root`
  - 最近 flush 状态
- 时间段查询和导出接口没有先计算日期跨度，也没有大范围降级或拒绝策略。

### 处理

- reasoning snapshot 统一补：
  - `schema_version = 2`
  - `analytics_ready = true`
- runtime metadata 补：
  - `analytics_started_at`
  - `analytics_state_root`
  - `analytics_last_flush_at`
  - `analytics_last_flush_error`
- 状态接口、独立观测接口、JSON 导出都带上这些硬信号。
- 大范围观测查询增加软降级：
  - 超过 `7` 天返回 `degraded=true`
  - `degrade_reason=date_range_too_large`
  - 不返回明细样本
- 第一版大范围导出曾增加明确拒绝：
  - 超过 `31` 天返回 HTTP `413`
  - 错误码 `reasoning_export_range_too_large`
  - 提示缩小范围或后续使用分片/压缩包导出
- 后续已升级为后台分段导出任务；详见上一条 2026-07-01 记录。

### 验证

- 红测：
  - `node .\scripts\test-gateway-e2e.mjs`
  - 先失败在 `status reasoning_behavior 缺少 schema_version=2`
- 修复后：
  - `node --check .\gateway.mjs`
  - `git diff --check`
  - `node .\scripts\test-gateway-e2e.mjs`

### 边界

- 这次先实现硬信号和大盘查询降级边界。
- 没有引入数据库。
- 后台分段导出已在后续记录中补齐，但压缩包导出仍未实现。
- 没有重启当前本机 `127.0.0.1:4610` 工作路由。

## 2026-06-30 reasoning 行为统计 runtime 状态未初始化会让旁路请求直接 502

### 现象

- `node .\scripts\test-gateway-e2e.mjs` 最早失败在：
  - `/v1/models 透传状态异常: 502`
- `/v1/models` 不在 reasoning 检查 endpoints 内，理论上应该只是旁路透传。

### 根因

- 普通代理请求进入后会立即调用：
  - `nextGatewayRequestId(runtime.reasoningBehavior)`
- 但 `runtime` 初始化时没有挂 `reasoningBehavior: createReasoningBehaviorState()`
- 旁路请求还没发到上游，就因为本地状态为空抛错，被顶层 catch 映射成 502。

### 处理

- 在运行时初始化对象中补齐：
  - `reasoningBehavior: createReasoningBehaviorState()`
- 这样所有普通代理请求进入时都能分配 `gateway_request_id`，旁路、检查、失败、重试都共享同一套采集状态。

### 验证

- `node --check .\gateway.mjs`
- `node .\scripts\test-gateway-e2e.mjs`

## 2026-06-30 inspected 主链 handler 如果不落样本，reasoning 大盘会只剩旁路和失败样本

### 现象

- UI 大盘补齐后，E2E 继续失败：
  - `reasoning 行为样本总数不正确`
- 状态接口里 `reasoning_behavior.summary.total_samples` 明显偏低，只看到旁路、拒绝或失败样本。

### 根因

- `proxyRequest()` 已经为每次 attempt 创建了 `reasoningSample` 和 `structureAccumulator`
- 但 `handleNonStreaming()` / `handleStreaming()` 没有接收和使用这两个对象
- handler 内部返回 `passed`、`observe_only`、`blocked`、`internal_retry` 时没有调用 `finalizeReasoningBehaviorSample()` 和 `recordReasoningBehaviorSample()`
- 流式分支也没有记录首 chunk、首内容、最终 chunk、usage 与结构信号。

### 处理

- `handleNonStreaming()`：
  - 补 usage、响应结构信号
  - 按 `passed` / `observe_only` / `blocked` / `internal_retry` 落样本
- `handleStreaming()`：
  - 补 `first_stream_chunk_at`、`first_content_at`、`final_chunk_at`
  - 累计 SSE payload 的 usage、模型信号和结构信号
  - 按 `passed` / `observe_only` / `blocked` / `internal_retry` / `disconnect` / `upstream_stream_terminated` 落样本
- `upstream_fetch_failed` 样本统一记录 `client_http_status = 502`
- CSV 导出补充流式时序、结构信号、内部重试与 stream termination 字段。

### 验证

- `node --check .\gateway.mjs`
- `node .\scripts\test-gateway-e2e.mjs`

## 2026-06-29 reasoning 统计如果只记“有正常上游响应的请求”，后面很多关键字段会永远缺失

### 现象

- 用户新要求变成：
  - 每一次请求都尽量详细
  - 连当前被拦截的请求也要详细落盘
  - 后续要区分 `gpt-5.4` / `gpt-5.5` 和 `reasoning.effort`
- 旧实现虽然已经有 reasoning 样本，但主要还是围绕“已检查响应”展开：
  - 正常透传和命中规则请求比较完整
  - 但像旁路透传、上游 `fetch failed`、请求体超限这类请求，要么没进样本，要么字段很薄

### 根因

- reasoning 样本之前是围绕 `upstreamResponse` 和检查链路补的
- 请求在这些更早的阶段失败时：
  - 还没进入 `handleNonStreaming()` / `handleStreaming()`
  - 甚至还没完成上游连接
- 结果会导致“统计总数看起来不少，但关键失败请求没有事实样本”

### 处理

- 把 reasoning 样本入口前移到 `proxyRequest()`：
  - 一开始就分配 `gateway_request_id`
  - 一开始就创建请求摘要 accumulator
- 落盘范围扩成：
  - 正常透传
  - observe_only
  - blocked
  - internal_retry
  - bypassed
  - upstream_fetch_failed
  - request_rejected
- 每条样本尽量保留：
  - 请求 headers 脱敏副本
  - 请求体大小 / sha256 / 摘要
  - 请求结构摘要
  - 上游状态 / 客户端状态
  - 失败摘要 / 响应摘要
  - `gpt-5.4` / `gpt-5.5` family
  - `reasoning.effort`
- 聚合新增：
  - `by_model_family`
  - `by_reasoning_effort`
  - `by_model_family_and_effort`

### 验证

- `node .\scripts\test-gateway-e2e.mjs`
  - reasoning analytics 状态接口新增 family / effort / family+effort 分桶断言
  - reasoning JSON 导出新增请求摘要、失败摘要、客户端状态断言
  - reasoning 日文件新增 `schema_version = 2` 和失败样本断言
- `node .\scripts\test-install-restore.mjs`
  - 安装/恢复回归继续通过

## 2026-06-29 reasoning 统计新增模型/思考等级样本后，模型一致性旧断言需要同步调整

### 现象

- 为了让 reasoning analytics 真正产出 `gpt-5.4` / `gpt-5.5` 与 `reasoning.effort` 分桶
- E2E 新增了几条带不同模型和 effort 的真实请求
- 结果 `model_insights.family_breakdown` 的旧精确断言直接失败
  - 例如 `gpt-5.4 total_checked` 从旧值涨到了新值

### 根因

- 这些新增请求不只是 reasoning analytics 的样本
- 同时也会进入原有 `finalizeModelInsights()` 统计
- 所以 `family_breakdown` 的精确计数必须跟着真实新增样本一起调整

### 处理

- 保留精确断言，不改成模糊的 `>=`
- 先打印实际 `family_breakdown` 真值确认影响面
- 再把 E2E 中这组旧计数同步更新到新口径

### 验证

- `node .\scripts\test-gateway-e2e.mjs` 通过

## 2026-06-29 reasoning 行为统计导出不能只读日文件，必须合并内存缓冲样本

### 现象

- 新增 reasoning 行为统计后：
  - 状态接口和管理页已经能看到最新样本
  - 但 `GET /__codex_retry_gateway/api/analytics/reasoning/export?format=json` 导出的 `samples` 为空或显著偏少

### 根因

- 运行中样本先进入内存 recent window 和 daily buffer
- 日文件写入是节流 flush，不保证每次请求后立刻落盘
- 导出接口如果只读取 `analytics/reasoning-behavior-YYYY-MM-DD.json`，会漏掉尚未 flush 的最新样本

### 处理

- 导出读取逻辑改成：
  - 先读日期范围内的日文件
  - 再合并当前内存里的 `reasoning_behavior_daily_buffers`
  - 最后统一排序并重新计算导出统计

### 验证

- `node .\scripts\test-gateway-e2e.mjs`
  - 新增 reasoning JSON 导出包含样本断言
  - 新增 reasoning CSV 导出包含表头断言

## 2026-06-29 主动探针测试夹具必须与 stateRoot / auth 查找规则对齐

### 现象

- 新增 reasoning 行为统计后，主动探针相关 E2E 超时
- 状态接口显示：
  - `active_probe.total_runs = 1`
  - 但 `recent_samples` 大量是 `401`
  - `error_excerpt = missing_authorization | authorization header required`

### 根因

- 网关读取鉴权时会按两条路径查找：
  - `path.dirname(codex_config_path)/auth.json`
  - `runtime.paths.stateRoot/auth.json`
- 不同测试场景的 `config.json` 布局不同：
  - 有的是 `<root>/config/config.json`
  - 有的是 `<root>/probe-runtime/config.json`
- 测试夹具若把 `state.json` / `auth.json` 写到错误层级，主动探针就会稳定落到 `401 indeterminate`

### 处理

- 保持 `buildRuntimePaths()` 规则不变：
  - 目录名为 `config` 时，`stateRoot = 上一级`
  - 其他情况，`stateRoot = config.json 所在目录`
- E2E 测试夹具按对应场景写入 `state.json` / `auth.json`
- 对关键 probe 场景额外补一份 `auth.json` 到 `codex_config_path` 同目录，避免目录布局差异再次误伤

### 验证

- `node .\scripts\test-gateway-e2e.mjs`
  - 主动探针长上下文 / warning / 缺鉴权场景全部恢复通过

## 2026-06-29 Issue #6：旧配置缺字段导致 PowerShell StrictMode 安装失败

### 现象

- 用户更新后执行：
  - `powershell -ExecutionPolicy Bypass -File .\scripts\launch-ui.ps1`
- 报错：
  - `The property 'intercept_streaming' cannot be found on this object`
  - 位置指向 `scripts\install-for-current-provider.ps1`

### 根因

- 旧版 `config.json` 没有 `intercept_streaming` / `intercept_non_streaming` / `guard_retry_attempts` 等新增字段
- PowerShell 脚本启用了 `Set-StrictMode -Version Latest`
- 在 StrictMode 下直接访问 `$existingGatewayConfig.intercept_streaming`，缺字段会抛异常，不能像普通 PowerShell 那样默认为 `$null`

### 处理

- `install-for-current-provider.ps1` 新增本地 helper：
  - `Get-OptionalPropertyValue`
- 所有可选旧配置字段统一通过 `PSObject.Properties[...]` 安全读取
- 缺失字段回落默认值：
  - `intercept_streaming = true`
  - `intercept_non_streaming = true`
  - `guard_retry_attempts = 3`
  - 其他字段沿用既有默认
- `scripts/test-install-restore.mjs` 增加旧配置缺字段后再次执行安装脚本的回归覆盖

### 跨平台补充

- 本轮专门重跑 Windows 和 Unix 入口测试
- 发现当前 worktree 缺 `.gitattributes`，导致 `.sh` 入口再次变成 CRLF，Bash 报：
  - `set: pipefail\r: invalid option name`
- 新增 `.gitattributes`：
  - `*.sh text eol=lf`
- 将现有 `.sh` 入口统一转为 LF

### 验证

- `node .\scripts\test-install-restore.mjs` 通过
- `node .\scripts\test-launch-ui.mjs` 通过
- `node .\scripts\test-launch-ui-unix.mjs` 通过

## 2026-06-29 命中拦截规则后不能继续把失败状态码暴露给 Codex

### 现象

- 规则拦截此前会向 Codex 返回本地 `502`
- Codex 遇到失败状态后会自动 `Reconnecting...`
- 连续重连达到上限后，会话可能断开
- 实测 `409` 和 `422` 也会触发 Codex 自动重连，不能作为最终拦截收口状态码

### 根因

- 网关把“本地规则拦截”伪装成 HTTP 失败状态返回给 Codex
- Codex 无法区分这是本地规则命中，还是上游真实故障
- 早期为了快速上线依赖 Codex 自身重连，导致命中规则时有断会话风险

### 处理

- 新增 `guard_retry_attempts`
  - 默认 `3`
  - 必须是大于等于 `0` 的整数
  - `0` 表示不做网关内部规则重试
  - 无上限，管理页保存后立即生效
- 仅当响应命中当前拦截规则且会被实际拦截时，网关内部重新请求上游
- 上游真实 HTTP `429` / `502` 等错误如果没有命中规则，继续原样透传给 Codex
- `fetch failed` 仍按既有上游连接失败逻辑处理，本轮不改变其语义
- 内部重试统计沿用现有 UI 口径：
  - 每次上游尝试计入代理请求总数
  - 每次被检查的响应计入被检查响应总数
  - 命中规则计入当前规则命中总数
  - 被吞掉重试或最终拦截计入实际拦截总数
- 命中日志动作：
  - `action=internal_retry remaining=N`：本次命中被网关吞掉，并继续内部重试，没有暴露给 Codex
  - `action=return_status_502`：重试次数为 `0` 或已达到上限，本次才真正向 Codex 返回拦截状态
  - `action=observe_only`：当前类型命中但配置为只观察不拦截

### 验证

- `node .\scripts\test-gateway-e2e.mjs`：
  - 覆盖非流式 `516 -> 128` 内部重试恢复为 `200`
  - 覆盖流式 strict `516 -> 128` 内部重试恢复为正常 SSE
  - 覆盖连续 `516 -> 516` 超过上限后才返回本地拦截状态
  - 覆盖上游真实 `429` 不触发规则内部重试并原样透传
- `node .\scripts\test-install-restore.mjs`：
  - 覆盖新装默认 `guard_retry_attempts = 3`
  - 覆盖旧配置迁移补默认值
  - 覆盖保存配置持久化 `guard_retry_attempts`

## 2026-06-28 长上下文主动探针从词数近似升级为 token 预算硬探针

### 现象

- 旧版 `long_context` 只按 `target_word_count` 构造重复文本
- 虽然能大致撞进 `>400K` 区间，但不能证明请求真的按目标模型口径到达了目标 token 预算

### 根因

- 上游当前不兼容官方 `responses/input_tokens` 计数接口
- 旧实现只能用词数近似，证据强度不够

### 处理

- 长上下文探针配置改为 `long_context.target_input_tokens`
- 探针先发送小样本校准请求，读取同一目标模型返回的 `usage.input_tokens`
- 再按真实返回口径估算并构造预算请求
- 样本与日志里落盘：
  - `target_input_tokens`
  - `observed_input_tokens`
  - `estimated_input_tokens`
  - `budget_source=response_usage`

### 验证

- 仓库回归：
  - `node .\scripts\test-gateway-e2e.mjs` 通过
- UI 文案回归：
  - “模型家族一致性” 改为 “模型家族一致性（被动探针）”

## 2026-06-28 主动探针图片输入误报 502 / transport_error

### 现象

- 主动探针里的 `image_input` 在真实上游上持续返回：
  - `502`
  - `transport_error` 或 `indeterminate`
- 但同一时段：
  - `long_context` 可以 `200 pass`
  - 用户手工实测 `gpt-5.4` / `gpt-5.5` 图片能力正常

### 根因

- 探针图片使用的是 `data:image/svg+xml;base64,...`
- 当前兼容链路对 `SVG data URL` 处理不稳定，真实现象会表现为上游拒绝、超时或被转写成 `502`
- 官方文档列出的常见视觉输入类型是 `png / jpg / gif / webp`，不包含 `svg`

### 处理

- 将主动探针内置图片从 `SVG data URL` 改为光栅 `PNG data URL`
- 保持探针请求结构不变，只替换图片 MIME 类型与内容
- 在 E2E 假上游里增加一条约束：
  - 若图片探针仍发送 `data:image/svg+xml`，则模拟上游异常
  - 这样可以防止后续回归把 `SVG` 又带回来

### 验证

- 仓库回归：
  - `node .\scripts\test-gateway-e2e.mjs` 通过
- 本机真实验证：
  - `gpt-5.5 image_input`：`200 pass`，证据为 `A`
  - `gpt-5.4 image_input`：`200 pass`，证据为 `A`

## 2026-06-26 独立 Codex Retry Gateway

### 设计边界

- 只解决 Codex 已可访问上游时的 `reasoning_tokens = 516` 重试问题
- 不替代 `cc-switch` 的协议路由转换
- 流式场景默认策略是：
  - 先缓存上游流
  - 一旦检测到命中 `516`
  - 统一返回 `502`

### 当前已知限制

- 如果上游只支持 Chat Completions、而 Codex 当前链路需要 Responses 协议转换，这个项目不处理该转换
- 这个项目依赖 Codex / Codex Desktop 自身的自动重试能力

### 本次已确认并修复的问题

1. `gateway.mjs` 非流式透传发头顺序错误
   - 现象：`ERR_HTTP_HEADERS_SENT`
   - 根因：`writeHead()` 在 `copyHeadersToClient()` 之前调用
   - 结果：正常 `128` 响应也会被打断

2. PowerShell 脚本在 `powershell.exe` 下的解析兼容性
   - 现象：脚本乱码并伴随解析异常
   - 根因：新脚本初版包含中文运行时字符串，且 `param(...)` 不在文件最前
   - 处理：运行时输出改成 ASCII，并把 `param(...)` 提前到文件顶部

3. `stop-gateway.ps1` 与 PowerShell 内置只读变量 `$PID` 冲突
   - 现象：安装脚本在重启 gateway 时失败
   - 处理：改用 `$gatewayPid`

4. `start-gateway.ps1` 启动 Node 时路径带空格
   - 现象：gateway 进程启动后立刻退出
   - 根因：`Start-Process` 参数未显式带引号
   - 处理：改为手工拼带引号的 `ArgumentList`

5. PowerShell 单元素数组落盘时被拆成标量
   - 现象：`reasoning_equals` 被写成 `516`，不是 `[516]`
   - 处理：在公共归一化函数里强制返回数组

6. 旧脏配置迁移后出现嵌套/拼接 endpoints
   - 现象：`endpoints` 可能变成嵌套数组，或出现一条用空格拼接的脏字符串
   - 处理：安装脚本合并 endpoints 时做递归拍平和空白拆分

7. 真实 Codex 客户端请求路径不是 `/v1/responses`
   - 现象：`codex exec` 在 gateway 关闭时真实报错地址是 `http://127.0.0.1:4610/responses`
   - 结论：默认配置必须同时覆盖：
     - `/responses`
     - `/chat/completions`
     - `/v1/responses`
     - `/v1/chat/completions`

8. UI 恢复动作最初采用“子进程拉起 restore 脚本”方案
   - 现象：浏览器拿到 `202`，但临时 `config.toml`、`state.json`、`gateway.pid` 都没有变化
   - 根因：恢复动作通过 detached 子进程接力时，链路可靠性不足，实际没有把恢复流程真正执行完
   - 处理：改为当前 gateway 进程直接复制备份、清理状态并自我退出

9. 新增内嵌 UI 管理页
   - 入口：`/__codex_retry_gateway/ui`
   - 能力：
     - 查看当前接管状态
     - 热更新 `reasoning_equals`
     - 热更新 `endpoints`
     - 热更新 `non_stream_status_code`
     - 开关 `log_match`
     - 一键恢复 Codex 原设置

10. 用户不接受 `cc-switch` 路由模式，且不希望手工改设置
   - 现象：仅有安装脚本和 UI 还不够，首次接管、再次拉起、重新打开 UI 仍需要手工串命令
   - 处理：新增 `launch-ui.ps1`
   - 结果：
     - 首次运行自动安装并打开 UI
     - 再次运行自动复用 `state.json + config.json` 并重启 gateway（这是当时的历史行为；当前实现配置等价且健康时为零写入、零重启）
     - 平时规则调整和恢复统一回到 UI 内完成

11. UI 需要动态显示实时日志、`516` 次数和占比
   - 现象：原 UI 只能改配置，看不到运行中的命中趋势
   - 处理：
     - 在 `gateway.mjs` 内增加运行期统计
     - 增加日志接口
     - UI 轮询显示“被检查响应总数 / 516 命中次数 / 516 占比 / 实时日志”
   - 统计口径：
     - 按本次 gateway 启动以来累计
     - `516` 占比 = `reasoning_tokens = 516` 的响应次数 / 被检查响应总数

12. macOS / Linux 不能直接使用现有 PowerShell 管理脚本
   - 现象：`launch-ui.ps1`、`restore-codex-config.ps1` 等入口绑定了 PowerShell 和 Windows 进程控制
   - 处理：
     - 新增跨平台 `node` 管理核心
     - 新增 `.sh` 包装入口：
       - `launch-ui.sh`
       - `restore-codex-config.sh`
       - `install-for-current-provider.sh`
       - `start-gateway.sh`
       - `stop-gateway.sh`
   - 结果：
     - Windows 继续走 `.ps1`
     - macOS / Linux 直接走 `.sh`
     - UI、状态文件、gateway 主逻辑保持同一套

13. Windows 主机上模拟 Unix shell 入口时存在路径与 Node 版本兼容问题
   - 现象：
     - Bash 入口最初找不到脚本路径
     - Bash 默认 `node` 版本过老，不支持现代语法
     - `node.exe` 需要 Windows 路径，而 shell 侧是 POSIX 路径
   - 处理：
     - 测试改成相对 POSIX 路径执行 `.sh`
     - `.sh` 优先选择 `node.exe`
     - 在 WSL / Bash 场景下把路径参数转换回 Windows 路径后再交给 `node.exe`

14. 上游流式连接中途终止时被误记为网关错误，首次瞬断也缺少最小重试
   - 现象：
     - 日志出现：
       - `TypeError: terminated`
       - `TypeError: fetch failed`
     - 其中一部分来自上游 SSE 中途断流，另一部分来自上游首次连接瞬时失败
   - 根因：
     - `handleStreaming()` 直接把 `reader.read()` 抛出的 `AbortError` / `TypeError: terminated` 冒到统一错误处理
     - `proxyRequest()` 对上游 `fetch()` 没有做一次轻量重试，首个瞬断会直接返回 `502`
   - 处理：
     - 新增预期流终止识别：
       - `AbortError`
       - `TypeError: terminated`
     - 这两类在流式处理中按“连接已结束”收口，不再记 `[error]`
     - 新增上游 `fetch failed` 的一次自动重试
     - 新增严格 `502` 流式模式：
       - 默认不再抢先透传 `200` 头和首个 chunk
       - 先缓存流，再根据 `reasoning_tokens` 决定透传或返回 `502`
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增 `/responses` 流式覆盖
       - 新增“上游半路断流不刷 error 日志”断言
       - 新增“首次 fetch failed 后第二次成功恢复”断言
       - 新增“流式 `516` 统一返回 `502`，不再先透传半截 chunk”断言
     - `scripts/test-install-restore.mjs` 继续通过

15. 管理页刷新会把代理请求总数加一
   - 现象：
     - 打开或刷新 `__codex_retry_gateway/ui` 后，页面里的“代理请求总数”会额外增加
   - 根因：
     - 浏览器自动请求 `/favicon.ico`
     - 网关未把该请求识别为管理页附属资源，落入普通代理路径并计入 `total_proxy_request_count`
   - 处理：
     - 在管理请求分支提前处理 `/favicon.ico`
     - 直接返回 `204`
     - 不再进入普通代理计数
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“管理页刷新相关请求不应增加代理请求总数”断言

16. 新增模型家族一致性检测与单请求高风险漂移检测
   - 目标：
     - 本地模型为 `gpt-5.4` / `gpt-5.5` 时，检查链路声明和行为是否符合 `1M` 家族特征
   - 处理：
     - 新增本地请求模型、上游声明模型、流式声明模型统计
     - 新增声明一致率与最近可疑样本
     - 新增 `400K` 家族异常检测
     - 新增单请求模型漂移检测
     - 新增疑似请求内重建/重试检测
   - 证据保留：
     - 每条可疑样本保留：
       - 本地期望模型
       - 上游声明模型
       - 流式声明模型
       - 首个观测模型
       - 最后观测模型
       - 模型集合
       - 指纹集合
   - 边界：
     - 声明一致不等于已证明真实运行一致
     - `400K` 家族异常只表示行为上疑似不符合 `1M` 家族
     - 单请求模型漂移与疑似请求内重建/重试都按高风险展示
     - 无法直接确认 provider 内部缓存重建
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增 `gpt-5.4` / `gpt-5.5` 一致声明断言
       - 新增 `mini` 声明不一致断言
       - 新增 `400000 context window` 异常断言
       - 新增单请求模型漂移断言
       - 新增疑似请求内重建/重试断言

17. 管理页内联脚本语法错误会导致整页状态全部不灌值
   - 现象：
     - `运行状态`、`拦截规则`、`模型家族一致性` 都显示为初始空值
     - 浏览器控制台报：
       - `SyntaxError: Invalid or unexpected token`
   - 根因：
     - 新增“日志证据”展示时，内联脚本里的 `join('\n')` 被模板 HTML 吃成了真实换行
     - 最终生成的 `<script>` 语法非法，初始化逻辑完全没有执行
   - 处理：
     - 改成 `join('\\n')`
     - 在 `scripts/test-gateway-e2e.mjs` 里新增“管理页内联脚本可被 `vm.Script` 解析”断言

18. Unix `.sh` 入口在 Bash 下因为 CRLF 行尾直接失败
   - 现象：
     - `scripts/test-launch-ui-unix.mjs` 失败
     - Bash 报错：
       - `set: pipefail\r: invalid option name`
   - 根因：
     - `.sh` 文件被写成了 `CRLF`
     - Bash 把 `\r` 当成命令内容的一部分
   - 处理：
     - 把所有 `.sh` 入口统一转成 `LF`
     - 新增仓库级 `.gitattributes`
       - `*.sh text eol=lf`

19. 最近可疑样本里的“查看日志”会在自动刷新后瞬间收起
   - 现象：
     - 点开“日志证据”里的 `查看 N 条`
     - 约 2 秒一次的页面轮询后会自动收起
   - 根因：
     - `renderSuspiciousSamples()` 每次轮询都会整体重写 `tbody.innerHTML`
     - `<details>` 的展开态属于 DOM 本地状态，节点被重建后自然丢失
   - 处理：
     - 给最近可疑样本增加签名比对
     - 样本数据没变化时不重绘
     - 样本数据有变化时保留用户已展开的 `data-sample-key` 状态并恢复
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“最近可疑样本未变化时不应重绘日志证据 DOM”断言
       - 新增“最近可疑样本刷新后已展开的日志证据不应自动收起”断言

20. 正常拦截流式 `516` 会被误报成 `single_request_rebuild_suspected`
   - 现象：
     - `/responses` 流式命中 `reasoning_tokens = 516` 被本地严格 `502` 正常拦截后
     - 管理页仍可能出现：
       - `single_request_rebuild_suspected`
   - 根因：
     - 流式 SSE 事件里的顶层 `id` 可能只是事件 id，不是响应 `response.id`
     - 监控层此前把流式 payload 顶层 `id` 也记进 `observedResponseIds`
     - 同一请求里多个事件 id 被误当成多个响应 id，触发“疑似请求内重建/重试”
   - 处理：
     - `extractPayloadResponseId()` 改为仅在非流式场景允许回退到 payload 顶层 `id`
     - 流式场景只认 `payload.response.id`
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“带事件 id 的 516 流式请求未返回 502”覆盖
       - 新增“正常拦截 516 不应计入疑似请求内重建/重试”断言
       - 新增“正常拦截 516 不应生成 single_request_rebuild_suspected 可疑样本”断言

21. 管理页实时日志时间显示与本机时间不一致，且代理请求总数与被检查响应总数差值缺少解释
   - 现象：
     - “实时日志”直接显示原始 UTC 时间串
     - `代理请求总数` 与 `被检查响应总数` 存在差值时，页面看不出是哪些请求造成的
   - 根因：
     - `renderLogs()` 直接输出 `entry.at`，没有复用 `formatTimestamp()`
     - `total_proxy_request_count` 统计的是所有进入普通代理分支的请求
     - `inspected_response_count` 只统计真正进入检查逻辑的响应
     - 像 `/v1/models` 这类未纳入 `endpoints` 检查范围的透传请求会进入代理总数，但不会进入被检查总数
   - 处理：
     - `renderLogs()` 改为统一走 `formatTimestamp()`
     - 新增运行期统计：
       - `bypassed_proxy_request_count`
       - `bypassed_proxy_path_counts`
       - `failed_proxy_request_count`
     - 在“运行状态”脚注里明确展示：
       - 总数计算口径
       - 当前差值
       - 未纳入检查的透传路径分布
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“实时日志应显示与系统时间一致的本地时间”断言
       - 新增“运行状态脚注应提示未纳入检查的透传路径”断言
       - 新增“代理请求总数与被检查响应总数的差值应能由透传请求和失败请求解释”断言

22. 管理页差值在慢请求进行中会继续放大，但页面之前没有把“进行中的代理请求”单独解释出来
   - 现象：
     - `代理请求总数` 与 `被检查响应总数` 的差值不只出现在透传或失败请求场景
     - 当普通代理请求仍在执行中时，差值会临时增大，但页面之前无法说明来源
   - 根因：
     - 缺少运行期 `active` 统计
     - `proxyRequest()` 也没有把普通代理请求生命周期包进开始/结束计数
   - 处理：
     - 新增运行期统计：
       - `active_proxy_request_count`
       - `active_proxy_path_counts`
     - 在普通代理请求进入后立刻记 `active start`
     - 无论成功、旁路、流式、非流式还是失败，都在 `finally` 里记 `active end`
     - “运行状态”脚注改成：
       - `代理请求总数 = 被检查响应总数 + 未纳入检查的透传请求 + 失败请求 + 进行中的代理请求`
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“代理请求进行中时应记录 active_proxy_request_count”断言
       - 新增“代理请求进行中时应记录 active_proxy_path_counts”断言
       - 新增“代理请求结束后 active_proxy_request_count 应回到 0”断言

23. 声明一致率把 `unknown` 也算进分母，导致百分比与“不一致次数 / 可疑样本”口径互相打架
   - 现象：
     - 管理页里“声明一致率”可能不是 `100%`
     - 但“声明不一致次数”仍然是 `0`
     - 最近可疑样本也没有 `model_family_mismatch`
   - 根因：
     - 一致率此前按：
       - `matched / total_checked`
     - 其中 `unknown` 表示本次没有拿到可比对的上游声明，它不该被计入“不一致”，却被错误计入了一致率分母
   - 处理：
     - 一致率改为只按已声明样本计算：
       - `matched / (matched + mismatched)`
     - `unknown` 继续单独保留，但不再拉低一致率
     - 管理页文案补充“未声明样本不计入分母”
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“声明一致率应只按已声明样本计算”断言
       - 新增 `gpt-5.4` / `gpt-5.5` 家族一致率排除 `unknown` 断言

24. 网关重启后管理页会把上一次会话的旧日志继续留在页面里，导致“实时日志时间仍不对”
   - 现象：
     - 网关已重启、`started_at` 已变成新会话
     - 但“实时日志”区域仍可能保留上一轮会话里的旧文本
     - `logsMeta` 会显示新的日志总数，`logsOutput` 却还是旧内容
   - 根因：
     - 管理页日志轮询依赖 `since_seq`
     - 网关重启后，新的日志序号会从小值重新开始
     - 页面若继续沿用旧的 `lastLogSeq` 做增量请求，会拿不到完整新日志
     - 旧页面内容因此不会被替换
   - 处理：
     - 页面保存上一轮 `metrics.started_at`
     - 检测到 `started_at` 变化后，立即清空增量游标并全量重拉日志
     - 若增量响应里的 `latest_seq` 小于当前游标，也自动回退为全量重拉
     - 管理页 HTML 与管理接口统一补 `cache-control: no-store`
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“网关重启后实时日志应重新全量加载并显示本地时间”断言
       - 新增“网关重启后不应继续保留上一次会话的旧日志”断言
       - 新增“检测到网关重启后应全量重拉日志”断言

25. 新增主动探针运行层，并与普通代理统计完全隔离
   - 目标：
     - 在不干扰 `proxyRequest()` 主链路的前提下，低频主动验证 `gpt-5.4` / `gpt-5.5` 声明契约
   - 处理：
     - 在 `gateway.mjs` 内新增 `active_probe` 配置和独立 `probeMonitor`
     - 新增主动探针状态快照 `active_probe`
     - 新增低频定时调度，不进入普通代理请求统计
   - 当前范围：
     - 长上下文硬契约探针
     - `gpt-5.5` 图片输入硬契约探针
     - 响应结构辅助探针
     - 身份一致性辅助探针
     - 训练截止日期 / 知识表现辅助探针
   - 边界：
     - 只做声明证伪，不做真实底层模型归因
     - 辅助探针默认只产出 `warning`
     - `transport_error` 不计入违约
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增 probe-only gateway 的 `violation` 断言
       - 新增 probe-only gateway 的 `warning` 断言
       - 新增“主动探针不应污染普通代理统计”断言

26. 管理页新增“主动探针”面板，并展示独立样本与日志证据
   - 现象：
     - 之前状态接口已有 `active_probe`，但管理页没有对应展示区域
   - 处理：
     - 新增主动探针概览卡片：
       - 状态
       - 最近目标模型
       - 最近一次运行
       - 通过 / warning / 违约 / transport error 次数
     - 新增最近主动探针样本表与日志证据
   - 验证：
     - `scripts/test-gateway-e2e.mjs`
       - 新增“主动探针状态未正确展示”相关 UI 断言
     - `scripts/test-install-restore.mjs`
       - 新增管理页包含“主动探针”与状态接口暴露 `active_probe` 断言

27. 管理页模板字符串里直接写反引号文案会让 gateway 启动即崩
   - 现象：
     - 新增“主动探针”说明文案后，`/__codex_retry_gateway/health` 超时
     - `node --check gateway.mjs` 报：
       - `SyntaxError: Unexpected identifier 'warning'`
   - 根因：
     - 管理页 HTML 本身位于 JS 模板字符串中
     - 文案里直接写了反引号包裹的 `warning` / `violation` / `transport_error`
     - 导致模板字符串被提前截断
   - 处理：
     - 把该段文案改成普通文本，不再在模板字符串里直接嵌反引号
   - 验证：
     - `node --check .\\gateway.mjs`
     - `node .\\scripts\\test-gateway-e2e.mjs`

28. 真实上游的长上下文主动探针使用大量唯一编号词，会把请求体打得过碎，导致探针极慢甚至先拿到 `502`
   - 现象：
     - 假上游 E2E 全绿
     - 但真实 `ai.input.im` 上，`gpt-5.4` 长上下文探针可能耗时接近 100 秒，甚至返回 `502`
     - 同一条探针改成高密度重复词后，可在几秒内正常返回 `200`
   - 根因：
     - 旧版 `buildLongContextProbeText()` 生成的是 `w000001`、`w000002` 这类大量唯一词
     - 真实上游在分词/前置服务处理这种超高基数输入时，负担远大于“相同 token 重复”的正常长上下文场景
     - 结果把本应用来验证 400K/900K 契约的探针，先打成了“上游服务暂时不可用”
   - 处理：
     - 长上下文探针改为高密度重复 `a` token
     - 仍保持总量超过 400K 级别，但避免因为输入构造方式本身制造伪 `502`
   - 验证：
     - `node .\\scripts\\test-gateway-e2e.mjs`
     - 真实本机路由 `POST /__codex_retry_gateway/api/probe/run`
       - `gpt-5.4 long_context` 从慢速 `502` 变为快速 `200 pass`

29. 主动探针样本之前只保留了 `start` 日志，且 `401/502` 这类上游错误摘要没有落进样本
   - 现象：
     - 管理页“最近主动探针样本”里的“查看”经常只能看到开始日志
     - `401`、`502 upstream_error` 等真实证据没有保留下来
     - `现在探测一次` 还会一直等待整轮探针跑完，真实上游慢时很像按钮卡死
   - 根因：
     - `collectProbeEvidenceLogs()` 在结果日志写入前就被调用
     - `error_excerpt` 只记录 `requestError`，不会从 HTTP 错误响应体提取摘要
     - `/api/probe/run` 同步等待 `safeRunActiveProbeOnce()` 全部完成后才返回
   - 处理：
     - 为主动探针样本补充：
       - `finish ... status=... result=... confidence=...`
       - `detail=...` 错误摘要
     - `error_excerpt` 改为优先保留响应体里的 `error.type/code/message` 或文本摘要
     - `/api/probe/run` 改为后台启动探针，立即返回 `202`
   - 验证：
     - `node .\\scripts\\test-gateway-e2e.mjs`
     - `powershell -ExecutionPolicy Bypass -File .\\scripts\\test-install-restore.ps1`
     - 真实本机路由状态接口：
      - `image_input` 样本可见 `upstream_error | Upstream access forbidden, please contact administrator`
      - `gpt-5.5 long_context` 样本可见 `upstream_error | Upstream service temporarily unavailable`

30. 流式 / 非流式拦截目标拆分后，命中统计不能等同于实际拦截统计
   - 现象：
     - 用户需要三种模式：
       - 仅拦流式
       - 仅拦非流式
       - 流式 + 非流式都拦
     - 如果只用旧的 `matched_response_count`，页面无法区分“命中了但当前配置只观察”和“命中了并实际拦截”
   - 根因：
     - 旧配置只有 `stream_action` 与 `non_stream_status_code`
     - 旧统计只有规则命中总数，没有按流式 / 非流式拆分，也没有 blocked 统计
     - 非流式命中被拦截时如果提前返回，模型一致性收口会漏掉这批响应
   - 处理：
     - 新增配置：
       - `intercept_streaming`
       - `intercept_non_streaming`
     - 默认双开，保持旧行为兼容
     - 后端和管理页都禁止两个开关同时关闭
     - 新增统计：
       - `matched_streaming_count`
       - `matched_non_streaming_count`
       - `blocked_response_count`
       - `blocked_streaming_count`
       - `blocked_non_streaming_count`
     - `matched_response_count` 继续表示规则命中次数，不改成实际拦截次数
     - 命中但未拦截时日志写 `action=observe_only`
     - 非流式命中无论拦截还是透传，都进入 `finalizeModelInsights()`
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node --check .\gateway.mjs`
     - `git diff --check`

31. 上游 API 不可用时不应刷网关内部错误堆栈
   - 现象：
     - 日志反复出现：
       - `[retry] upstream fetch failed attempt=1 ...`
       - `[error] TypeError: fetch failed`
     - 用户确认这类报错来自上游 API 异常，不是 gateway 自身逻辑崩溃
   - 根因：
     - 统一 catch 把重试后仍失败的上游 `fetch failed` 当成普通 gateway 内部错误记录
     - 结果日志里出现大段堆栈，容易误判为本地网关问题
   - 处理：
     - 保留一次轻量重试
     - 重试后仍失败时继续返回 `502`
     - 响应错误类型改为：
       - `type=upstream_error`
       - `code=upstream_fetch_failed`
     - 日志改为摘要：
       - `[upstream-error] fetch failed after retry path=... message=fetch failed`
     - 其他未知错误仍继续记录 `[error]` 堆栈
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
       - 新增连续上游 fetch failed 返回 `upstream_error` 断言
       - 新增日志不包含 `[error] TypeError: fetch failed` 断言

32. 管理页运行状态移除旧 516 专属卡片，改为实际拦截口径
   - 现象：
     - 用户希望删除 `516 命中次数`
     - `当前规则命中总数` 放到原 `516 命中次数` 位置
     - `516 占比` 改为 `实际拦截占比`
     - `实际拦截总数` 放到原 `516 占比` 位置
   - 根因：
     - 拦截目标拆成流式 / 非流式后，`516` 专属统计不再是管理页最核心口径
     - 用户真正关心的是当前规则命中、实际拦截总数和实际拦截占比
   - 处理：
     - 管理页移除 `516 命中次数` 与 `516 占比` 卡片
     - 运行状态卡片顺序调整为：
       - 当前规则命中总数
       - 实际拦截总数
       - 实际拦截占比
     - `实际拦截占比 = blocked_response_count / inspected_response_count`
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
     - `node .\scripts\test-install-restore.mjs`

33. 管理页运行状态脚注会把大量透传路径完整展开，导致 UI 爆长
   - 现象：
     - 当 gateway 代理真实前端站点时
     - `运行状态` 脚注会把 `/assets/*`、`/login`、`/logo.png`、`/api/v1/settings/public` 等透传路径全部平铺出来
     - 整块说明文字会被撑得很长，阅读体验很差
   - 根因：
     - 管理页脚注里的 `formatPathCounts()` 直接把所有路径计数 `join('，')`
     - 没有做条目数收敛或摘要化
   - 处理：
     - 保留路径分布提示，但只展示按次数排序后的前 `3` 项
     - 剩余条目统一收敛成 `其余 N 项`
     - 进行中的代理请求路径说明继续保留，不改统计口径
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
       - 新增“运行状态脚注应对过多透传路径做摘要收敛”断言
       - 新增“不应把所有透传路径完整展开”断言
       - 新增“进行中的代理请求路径仍应展示”断言
     - `node --check .\gateway.mjs`
     - `git diff --check`

34. 请求体超过本地上限时不应误记成 gateway 内部错误
   - 现象：
     - 日志出现：
       - `[error] Error: 请求体超过限制: 104857600 bytes`
     - 用户容易误判成 gateway 自身崩溃或上游异常
   - 根因：
     - `readRequestBody()` 超限时直接抛普通 `Error`
     - 顶层统一 catch 会把它按通用 `502 gateway_error` 和 `[error]` 堆栈收口
   - 处理：
     - 为请求体超限增加单独错误语义：
       - HTTP `413`
       - `type=gateway_rejection`
       - `code=request_body_limit_exceeded`
     - 日志改为摘要：
       - `[gateway-reject] request body too large path=... limit=... message=...`
     - 继续计入 `failed_proxy_request_count`
   - 额外修正：
     - 原默认 `request_body_limit_bytes = 10MB` 会挡住真实 Codex 大上下文请求
     - 默认值上调到 `100MB`
     - 安装脚本和复用迁移会把旧默认 `10MB` 自动升级到新默认
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
       - 新增“超限请求体应返回 413”断言
       - 新增“超限请求体应返回 request_body_limit_exceeded”断言
       - 新增“超限请求体应记录为 gateway-reject 摘要日志”断言
       - 新增“不应记录 [error] Error: 请求体超过限制”断言
     - `node --check .\gateway.mjs`
     - `git diff --check`

35. state 声称已安装不等于 provider 正在接管，配置迁移失败也不能把原健康 gateway 留在停止状态
   - 现象：
     - 电脑断电或外部 provider 工具改写后，`state.json` 仍存在，但 Codex `base_url` 可能已经绕过 gateway。
     - 重复运行启动入口会无条件重写配置或重启健康 gateway。
     - PID 文件指向存活进程时，如果该进程不是健康 gateway，旧逻辑仍可能误判为已运行。
     - PID 复用或陈旧 PID 指向无关存活进程时，旧重启逻辑会直接终止该进程。
     - `latest_backup_path` 为空时重新接管，后续“恢复原配置”没有可用恢复点。
     - 切换到新的真实 provider 时，旧逻辑会复用上一 provider 的有效备份，导致恢复到错误 provider。
     - `latest_backup_path` 指向目录时，旧恢复逻辑会先停止 gateway，再在复制阶段失败。
     - state 仍在但 gateway `config.json` 丢失时，退回安装分支会把已经指向 gateway 的 Codex 配置误存成恢复点。
     - `config.json` 丢失且旧 gateway 仍健康时，失败迁移会遗留新配置或丢失健康实例的 PID 管理状态。
     - 直接调用 install 时仍走独立旧逻辑，无法复用 launch 的运行时配置恢复和回滚事务。
     - start 未指定 restart 时只要 PID 存活就直接返回，陈旧 PID 会阻止真正启动。
     - stop/restore 在 `config.json` 丢失时无法验证进程，却会删除 PID/state 并留下占端口的孤立 gateway。
     - 新进程健康等待只看 HTTP 200，可能接受另一进程返回的 health。
     - 新 child 保持存活但 health 超时/身份不匹配时，start 抛错却不终止自己创建的 child；上层 stop 又因无法验证而拒绝终止，形成孤立进程。
     - PID 文件写入位于清理边界外时，写盘失败会在 health 验证前直接逃逸，同样留下无 PID 的 child。
     - 当前 provider 与 state 记录的 provider 不一致时，旧逻辑仍可能借用另一 provider 的 `original_base_url`。
     - 迁移 listen 地址后若新端口启动失败，旧健康 gateway 已被停止，文件虽然回滚但服务没有恢复。
   - 根因：
     - 安装身份、provider 当前接管状态、gateway 配置迁移需求与进程健康状态被混成一个布尔判断。
     - 回滚按整个 `catch` 粗粒度重写所有文件并停止进程，没有记录本次实际发生的写入和生命周期动作。
     - 备份逻辑只覆盖首次安装，没有区分“provider 指向真实上游”与“provider 已指向已管理 gateway”。
     - 退回安装分支时没有再次校验 state 的 provider 身份，Node 还只检查备份路径存在，没有确认它是普通文件。
   - 处理：
     - 安装身份按 `provider_name + codex_config_path + state/config` 判断；provider 漂移只恢复 `base_url`，不替换既有 upstream。
     - gateway 运行状态同时检查 PID 与 health；健康且配置无变化时保持文件字节、mtime、PID 和备份目录不变。
     - health 返回当前 `process_id`；只有它与 PID 文件一致时才允许停止进程，无法证明身份时只移除陈旧 PID。
     - 手工 install 作为 launch 的无 UI 包装，首次安装写入函数只由 launch 判定后内部调用，不再维护第二套恢复控制面。
     - start 无论是否要求 restart 都先校验 PID 与 health 身份；身份不匹配时只移除 PID 并继续启动。
     - stop/restore 在磁盘配置缺失时使用 state 的 gateway 地址读取 status，并再次绑定 PID；无法验证时抛错且保留 PID/state。
     - 启动后的 health 等待接收新 child PID，只有响应 `process_id` 匹配才返回成功。
     - start 从 PID 文件写入开始包进本地事务；写入、child 存活检查或 health 等待失败时直接终止自己创建的 child并等待退出。
     - 只有复查确认 child 已退出且 PID 文件仍等于该 child PID 时才删除；强制终止后仍存活则保留 PID，再重新抛出原始启动错误。
     - provider 指向真实上游且备份缺失/不可用时，接管前创建一次真实配置快照并写回 state；切换 provider 时强制创建当前 provider 的独立恢复点；provider 已指向 requested/state/config 中任一已管理 gateway 时不创建伪备份。
     - state 存在但 gateway 配置丢失时可以按已知 `original_base_url` 重建配置；旧 gateway 仍健康时优先从绑定 PID 的状态接口取回运行时配置并进入 reuse 事务；只有 provider 身份与配置路径匹配时才允许借用该 upstream。
     - 备份路径必须是普通文件；目录或失效路径在停止 gateway 前直接拒绝。
     - 配置迁移使用动作级回滚，只恢复本次实际写过的文件；启动失败时清理失败实例，恢复旧配置，并在旧实例原本健康时重新拉起。
   - 验证：
     - `node .\scripts\test-launch-ui.mjs`
       - 覆盖重复启动零写入、provider 漂移、直接 start/launch 的陈旧存活 PID 防误杀、错误 PID health 200 拒绝、PID 写失败与启动验证失败的 child/PID 清理、跨 provider 备份隔离、目录恢复点拒绝、缺失配置失败迁移和旧健康实例恢复。
     - `node .\scripts\test-launch-ui-unix.mjs`
       - 对 Unix/Node 管理核心执行同构场景。
     - `node .\scripts\test-install-restore.mjs`
       - 验证首次备份、手工 install 复用 launch 控制面、配置丢失重建、provider 身份与备份隔离、缺失配置 restore 进程收口、目录恢复点和恢复闭环未回归。

36. 主动探针不能把一个模型的 reasoning effort 画像无条件套给所有目标模型
   - 现象：
     - 最近真实请求为 `gpt-5.6-terra / ultra` 后，五模型主动探针会给 5.4、5.5 和 `gpt-5.6-luna` 也发送 `ultra`。
     - 上游可能因 effort 超出目标模型能力返回 `400`，探针再把该错误误当成模型契约违约证据。
   - 根因：
     - `activeProbeRequestProfile` 只有一个全局 effort，`applyActiveProbePayloadProfile()` 没有结合 payload 的目标模型做能力约束。
     - 被动采集支持完整 effort 集合与主动探针合法出站参数被混成同一集合。
   - 处理：
     - 被动采集继续完整接受 `minimal / low / medium / high / xhigh / max / ultra`。
     - 主动探针出站按目标家族约束 effort：5.4/5.5 为 `low..xhigh`，5.6 sol/terra 为 `low..ultra`，5.6 luna 为 `low..max`。
     - 长上下文探针日志记录最终实际发送的 effort，不再记录裁剪前画像。
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
       - 覆盖 5.6 三变体 × `minimal..ultra` 全采集矩阵、相似模型前缀隔离和公式模式跨模型 516/1034。
       - 先证明五模型请求全部错误继承 `ultra`，再验证各目标模型收到自己的合法上限值，并验证 `minimal` 统一按探针下限裁剪为 `low`。

37. AGOS 测试治理矩阵的 Root 应指向 rules component，不是产品仓根
   - 现象：
     - `generate-test-governance-matrix.ps1 -Root D:\Android_source\ai-growth-os` 报 `test governance profiles missing`。
   - 根因：
     - 该脚本把 `-Root` 解释为 rules root，并固定读取 `<Root>\registry\test-governance-profiles.yml`。
   - 处理：
     - 使用 `-Root D:\Android_source\ai-growth-os\components\rules`。
   - 验证：
     - 报告返回 `TEST_MATRIX_STATUS=ready`、`SIBLING_REGRESSION_GUARD_STATUS=passed` 和 `TEST_GOVERNANCE_MATRIX_OK`。

38. 严格 reasoning 全流缓冲会把客户端首字时间拖到接近响应完成，直接透传与超时改写必须按是否已写客户端分流
   - 现象：
     - 上游已经持续产生 SSE，但客户端长时间看不到首个有效输出，观测上首字时间接近整轮完成时间。
     - 如果为降低延迟直接提前写响应头，后续命中规则、Capacity、429 或 timeout 时已无法安全改写为 `502`。
   - 根因：
     - 既有 strict reasoning 路径必须在完整解析后才能判断 token/结构命中，因此会缓存整轮 SSE。
     - 上游首 chunk、首 content 与客户端首写是三个不同时间点；旧采集没有完整区分。
     - HTTP 响应一旦开始透传，状态码和已写字节不可撤回，不能在同一响应里重新派发并拼接第二轮结果。
   - 处理：
     - `intercept_rule_mode=none` 禁用 reasoning 命中、续写和专用剥离，未启用 latency guard 时直接边读边透传。
     - none + latency guard 只缓存首个有效输出前的 lifecycle/metadata，固定上限 `1MiB`；文字、commentary、final、tool/function call 才算 progress。
     - 总 deadline 从第一次上游派发开始并跨内部 attempt 保持不变；首 progress 重试与 reasoning、续写、Capacity、429 共用 `guard_retry_attempts`。
     - 未透传时 timeout 可返回稳定 `502`；已透传后只取消上游并断开连接，记录 `timeout_disconnected_after_forward`，不得伪装为 502。
     - analytics schema 升级为 `3`，补充 `policy_*`、`retry_*`、客户端首写、timeout 和 forwarding 字段；旧样本缺字段统一保持 `null`。
     - Windows/Unix 启动控制面保留合法 `none`、动作枚举和嵌套 `latency_guard`；旧 Capacity 布尔仅在新动作缺失时参与迁移，正确配置二次启动保持配置字节、mtime 和 PID 不变。
   - 验证：
     - `node .\scripts\test-gateway-e2e.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node .\scripts\test-launch-ui.mjs`
     - `node .\scripts\test-launch-ui-unix.mjs`
     - `node --check .\gateway.mjs`
     - `node --check .\scripts\admin-lib.mjs`
     - PowerShell Parser AST 检查 `common.ps1`、`install-for-current-provider.ps1`、`launch-ui.ps1`
     - `git diff --check`

39. Retry-After 等待、客户端断连和前导缓冲必须在同一 attempt 内按最终事实收口
   - 现象：
     - 已完整收到 429 并进入 Retry-After 等待后，总 deadline 到期会从外层直接 `return`，客户端既收不到 502，也没有结束响应。
     - 该 attempt 在等待前已被落成 `http_429_internal_retry`，再次走 timeout 会产生重复或矛盾样本。
     - none + latency guard 会先把越界 chunk 压入前导数组，再发现已超过 `1MiB` 并刷新，因此固定值不是严格内存上限。
     - 客户端主动断开与上游断流共用 AbortError，若不先检查客户端信号会误记为 upstream terminated。
   - 根因：
     - 策略 handler 过早完成 retry 计数、模型统计和 attempt 样本，等待结果不再拥有可收口的原始 sample。
     - 外层只把 `waitForRetryDelay=false` 当作停止信号，没有区分 total timeout 与 client disconnect。
     - 前导缓冲在 push 后才比较累计字节数，单个网络 chunk 可以让数组瞬时越界。
   - 处理：
     - 策略 handler 只返回 retry 意图；等待真正完成后才记录策略 retry、扣共享预算并创建下一 attempt。
     - 等待被总 deadline 中断时，用同一未完成 sample 调用 timeout 收口并返回 `upstream-total-timeout` 502；客户端断开则记录 `client_disconnected`。
     - 前导 chunk 在 push 前计算累计值；将越界时先刷已有块，当前 chunk 直接写给客户端。
     - `endpoints` 作为 reasoning、Capacity、429、latency 的统一管理边界；timer 阈值限制为 `0..2_147_483_647`。
   - 防回归：
     - `node .\scripts\test-gateway-e2e.mjs` 使用两个独立临时网关做确定性故障注入，分别覆盖 deadline 中断等待和前导数组硬上限。
     - deadline 用例要求 HTTP 502、`upstream_total_timeout`、只发一次上游请求且只落一个 `total_timeout_returned_502` sample。
     - 缓冲用例要求大于 `1MiB` 的无 progress 元数据仍返回 200，并记录 `timeout_response_control_lost=true` 与 `response_forwarding_started=true`。

40. 分层策略的 attempt 统计、流解析和配置幂等必须覆盖断连与非标准响应
   - 现象：
     - 客户端在上传请求体时断连会被误记成 `request_rejected + 413`，看起来像请求体超限。
     - SSE 长时间没有事件分隔符时，未完成事件字符串可持续增长；慢速 `text/plain` 等非 SSE 流也不会结束首 progress 计时。
     - timeout、Retry-After 等待中断连和 observe-only 命中后断连会出现 inspected/failed 重复、timeout 不进 inspected 分母或 `matched_current_rule` 丢失。
     - `latency_guard` 等对象仅调整成员顺序时，安装/启动脚本仍会写盘，并可能重启已经健康的 gateway。
   - 根因：
     - 请求体读取异常统一走 413 分支，没有区分 `ECONNRESET` / request abort，也没有保留实际已读字节。
     - SSE parser 只等待分隔符后再切块，非 SSE chunk 又没有作为有效输出信号。
     - inspected 计数散落在多个 timeout、策略等待和 stream catch 分支，没有 attempt 级幂等；断连收口使用了默认 `matched=false`。
     - 配置比较直接比较序列化文本，错误地把对象键顺序当成配置语义；数组顺序则必须继续保留。
   - 处理：
     - 请求体读取错误携带 `requestBodyBytesRead`；只有真实超过上限才记录 `413 request_rejected`，客户端断连记录 `client_disconnected` 和实际读取字节。
     - SSE 未完成事件超过 `1MiB` 后进入 bounded discard 状态，只保留识别后续边界所需的尾部；非 SSE 的首个非空 chunk 直接标记 first content/progress。
     - 使用 attempt sample 级 `recordInspectedResponseForSample()` 去重；取得上游响应后的 timeout 计入 inspected，Retry-After 断连不再同时增加 failed，observe-only 断连复用已经观察到的规则命中事实。
     - Node 与 PowerShell 配置比较都递归排序对象键，但保持数组原顺序，合法配置仅成员换序时不写盘、不改 mtime、不重启 PID。
   - 防回归：
     - `test-gateway-e2e.mjs` 覆盖上传断连、慢速非 SSE、超大无分隔 SSE、Retry-After 断连、timeout 计数恒等式和 observe-only 命中后断连。
     - `test-install-restore.mjs`、`test-launch-ui.mjs`、`test-launch-ui-unix.mjs` 都覆盖嵌套配置成员换序后的字节、mtime 与 PID 幂等。

41. Windows 已退出进程对象仍可能存在，不能只凭 Get-Process 判断存活
   - 现象：
     - `test-launch-ui.mjs` 稳定失败于 `PowerShell failed-start cleanup left its child PID file behind`。
     - PowerShell cleanup helper 已返回，子进程也确实停止，但 PID 文件没有删除。
   - 根因：
     - Windows 上已终止进程在父进程仍持有句柄时，`Get-Process -Id` 短时间仍能返回对象，此时对象的 `HasExited=true`。
     - `Test-ProcessAlive` 旧实现只要 `Get-Process` 成功就返回 true，导致 `Stop-FailedGatewayStart` 跳过 PID 文件清理。
   - 处理：
     - `Test-ProcessAlive` 改为返回 `-not $process.HasExited`；找不到进程时仍返回 false。
   - 防回归：
     - RED：`node .\scripts\test-launch-ui.mjs` 稳定失败于失败启动 PID 文件残留。
     - GREEN：同一命令通过 `PASS launch-ui flow`；随后四套 E2E 串行 fresh 通过。

42. SSE 检查与 Retry-After 必须防止协议误标、超大事件和 timer 排序绕过
   - 现象：
     - 精确 Capacity 特征优先于通用 429 后，Capacity 429 会忽略正值 `Retry-After` 并立即重试。
     - 事件循环阻塞时，Retry-After timer 可在总 deadline timer 回调前恢复 continuation，导致 deadline 已过仍派发新 attempt。
     - SSE parser 只识别 `\n\n` / `\r\n\r\n`，误标为 `text/plain` 的合法 JSON SSE、`\n\r\n` 混合空行和单个超过 1 MiB 的 completed 事件会丢失 reasoning/结构信号。
     - parser 旧实现先拼接完整字符串再检查长度，不是严格 1 MiB 状态上限；observe-only 命中后 timeout 又会把样本 `matched_current_rule` 覆盖为 false。
   - 根因：
     - Retry-After 解析错误地依赖策略 trigger，而不是实际 HTTP 429 状态；等待结束后只依赖 timer abort，没有按墙钟复核 deadline。
     - SSE framing 使用字符串固定分隔符和 Content-Type 单一判定；超限事件被静默丢弃，严格保护把“无法检查”误当成“未命中”。
     - inspected helper 只更新计数，不把已经观察到的命中事实写回 attempt sample；timeout 收口硬编码 `matched=false`。
   - 处理：
     - 所有实际 HTTP 429（包括 Capacity）统一解析 `Retry-After`；等待完成后调用 latency guard 墙钟检查，过期时复用当前 attempt 返回总 timeout 502。
     - parser 改为 Buffer 字节级 framing，支持 LF、CR、CRLF 混合空行；正常状态最多保存 1 MiB，discard 状态最多保存 3 字节边界尾巴，并按 64 KiB 分片扫描输入。
     - 非 JSON 流式响应同时做有界 `data: {json}` 识别；普通非 SSE 非空 chunk 仍算首 progress。
     - `none`/observe-only 的超大事件保持透传并记录检查失败；严格 reasoning 保护返回 `502 response_inspection_limit_exceeded`，样本落 `final_action=response_inspection_limit_exceeded` 与同码 failure summary。
     - attempt inspected helper 一旦观察到命中即写回 sample；timeout 三个最终分支继承该值。
   - 防回归：
     - `test-gateway-e2e.mjs` 新增 Capacity 正值等待、late timer deadline、混合换行、误标 Content-Type、超大 protected completed、parser 硬上限故障注入和 observe-only timeout 七组反例。
     - 2026-07-15 Codex bundled Node 四套 E2E 串行 PASS，六个 JS syntax、PowerShell AST、`git diff --check` 与临时进程审计 PASS。

43. 策略重试的同步收口、SSE EOF 和 disconnect 检查失败必须按不可撤回边界处理
   - 现象：
     - Retry-After timer 恢复时虽然 deadline 尚余约 20 ms，但旧 retry attempt 的同步 analytics 入库可以阻塞事件循环；第二次上游请求最终在总 deadline 之后才真正到达。
     - 误标 `text/plain` 的 SSE 首 chunk 只有 `data:`、JSON 位于下一 chunk 时，会被当成普通文本 progress。
     - 唯一 `response.completed` 事件用 `\r\r` 结束后立即 EOF 时，最后一个 CR 一直被保留等待潜在 LF，516 可绕过最终规则判断。
     - `stream_action=disconnect` 已发送 200 响应头后遇到超过 1 MiB 的受保护事件，旧超限分支因不是 strict-502 模式而继续透传。
   - 根因：
     - “调用 `fetch()` 返回 Promise”不等于请求已经离开 Node/Undici 事件循环；在其后立即同步收口仍可能挡住真实网络派发。
     - 误标 SSE 嗅探只接受 `data: {` 或 `data: [DONE]`，没有在字段前缀阶段切换到 SSE framing。
     - chunk 解析必须把末尾 CR 保留到下一块判断 CRLF，但 EOF 分支没有允许尾随 CR 的 final flush。
     - 检查上限只受 `strict502Mode` 控制，没有覆盖 reasoning 规则启用但响应已不可改写的 disconnect 模式。
   - 处理：
     - policy retry 等待完成后先保留旧 attempt 上下文；下一轮在派发前做最终墙钟检查。过期时用旧 sample 返回总 timeout；未过期时启动下一 fetch 并让出两个有界事件循环轮次，再按预先捕获的旧 attempt 结束时间同步完成日志、计数和样本，不等待下一响应头。
     - `total_proxy_request_count` 与 active 计数移动到实际 fetch attempt，未派发的 deadline 分支不计数，也不记录新 attempt。
     - 误标 SSE 从行首 `data:` / `event:` / `id:` / `retry:` / comment 前缀开始识别；EOF 使用只在终止阶段允许尾随 CR 的 `flushSsePayloads()`，完整事件继续进入模型、usage、结构与 reasoning 累积。
     - reasoning 流式保护启用且检查超限时统一 fail-closed：未写响应返回专用 502；已写响应取消 reader/upstream、销毁下游并记录 `response_inspection_limit_disconnected_after_forward`。
   - 防回归：
     - deadline 故障注入让旧 `http_429_internal_retry` 样本同步入库跨过总 deadline，并断言第二次上游实际接收时间仍早于 deadline；第一版仅提前创建 fetch Promise 仍以 239 ms 对 220 ms 失败，最终后移同步收口后转绿。
     - E2E 覆盖 `data:` 与 JSON 跨 chunk并暂停、纯 CR completed 后立即 EOF、disconnect 已写响应后的受保护超大事件断连和专用样本。
     - 2026-07-15 Codex bundled Node 四套 E2E 串行 PASS，六个 JS syntax、三份 PowerShell AST、`git diff --check` 与仓库临时 Node 进程 0 残留。

44. 所有共享 retry、误标 SSE 和 attempt 计数必须使用统一状态机口径
   - 现象：
     - 第三批最终 deadline 闸门只覆盖 Capacity/429；reasoning guard、续写和首 progress timeout 的同步折叠、日志或样本收口仍可跨过 deadline 后继续派发。
     - 旧 policy sample 等到下一 fetch 返回响应头才落盘；下一 fetch 挂起时旧样本长期不可见，duration/TPS 还包含下一 attempt 的等待。
     - 误标 SSE 只识别完整字段前缀，首 chunk 为 `d` / `eve` / `i` / `ret` 会被误算普通文本 progress；反向把完整 `id:` / `retry:` / comment 普通文本永久当 SSE。
     - 流首 UTF-8 BOM 会让首行变成 `\uFEFFdata:`，唯一 completed 事件中的 516 被漏掉。
     - EOF flush 才确认命中时，disconnect 模式因不能返回 502 而被降成 observe-only；final-answer-only 同样受影响。
     - 前一 attempt 已记 inspected 后，下一 fetch failure 只记录样本却不增加 failed，破坏 `total = inspected + bypassed + failed + active`。
   - 根因：
     - retry 的预算递增、样本完成和继续循环分散在四个分支，没有统一的“未派发 pending -> deadline gate -> 已派发”状态。
     - 用 fetch Promise resolve 当作派发确认会把旧 attempt 生命周期绑定到下一响应头；只创建 Promise 或只让出一次 `setImmediate` 又不足以让 Node/Undici 在确定性故障注入下写出请求。
     - Content-Type 误标本身存在协议歧义，需要待判态，而不是遇到完整保留字段就永久切换布尔值。
     - request-level outcome 不能替代 attempt-level inspected/failed 分类。
   - 处理：
     - 四种 retry 都生成 `pendingRetryDispatch`，不提前扣预算或完成 sample；下一轮可覆盖首 progress timeout 地复核总 deadline。允许派发时先启动 fetch 并连续让出两个 check/poll 轮次，再完成旧 sample；过期时仍用旧 sample 返回总 timeout。
     - pending 对象捕获 `requestFinishedAtMs` 与 `latestLogSeq`；旧样本不等待下一响应头，挂起 fetch 下仍及时可见，duration/TPS 不跨 attempt。续写次数与 timeout retry 次数也只在进入派发轮次后增加。
     - parser 使用有界 tri-state：字段名部分前缀保持待判，JSON data 确认为 SSE，完整不可识别事件回退普通文本；parser 副本忽略可跨 chunk 的流首 UTF-8 BOM，原始下游字节不改。
     - EOF 最终命中且 `stream_action=disconnect` 时统一记录实际 blocked/matched，取消上游并 `res.destroy()`；reasoning 与 final-only 共用该分支。
     - 当前 attempt 尚未 inspected 而失败时在内层 catch 单独增加 failed 并写 request outcome，外层兜底不再因前序 inspected 状态漏计或重复计数。
   - 防回归：
     - 同一计时故障模块分别让 `http_429_internal_retry`、`internal_retry`、`continuation_recovery`、`first_progress_timeout_internal_retry` 的同步入库跨过 220 ms deadline，四类第二次上游请求都必须在 deadline 前实际收到。
     - 第二 fetch 延迟 800 ms 且 latency guard 关闭时，旧 429 sample 必须在 250 ms 观测窗口内出现，且自身 duration 小于 500 ms。
     - E2E 覆盖 `d/eve/i/ret` 字段内部拆分、`id:`/comment 普通文本回退、BOM completed 516、纯 CR EOF reasoning/final-only disconnect，以及 429 后连续 fetch failure 的全局计数恒等式。

45. SSE 候选组合与 latency 完成路径不能依赖剩余 buffer 或 timer 回调顺序
   - 现象：
     - 误标 `text/plain` 的首个 completed 事件超过 1 MiB 时，超限瞬间尚未解析 JSON，`sse_like=false`，516 事件被 discard 后可按未命中透传。
     - UTF-8 BOM 单独占一个 chunk 时，parser 删除 BOM 后 buffer 为空，但原始 chunk 非空，旧逻辑会错误清除首 progress timer。
     - 同一 chunk 为 `id: ordinary\n\nd` 时，完整非 JSON block 已应回退普通文本；parser 消费该 block 后只剩候选 `d`，旧逻辑重新进入 pending 并返回错误的首 progress 502。
     - timer 回调被事件循环延迟时，非流式 body 或流式 progress/EOF 可先恢复并清 timer，使 first-progress 或 total 硬阈值失效。
   - 根因：
     - `sse_like` 只表达已确认 SSE，无法表达“超限前是候选”；progress 又只从解析后剩余 buffer 反推，丢失 BOM removal 与本 chunk fallback 事实。
     - latency guard 只有 timer phase，没有保存首 progress 绝对截止时间；完成路径默认 timer 已按时执行。
   - 处理：
     - parser state 增加 BOM removal、unrecognized event、active candidate 与 oversized candidate 计数；`inspectSseChunk()` 返回本 chunk 事实。候选超限参与 inspection failure，BOM-only 不算 progress，unrecognized fallback 优先于尾随候选。
     - guard 保存 `firstProgressDeadlineAtMs`；`markFirstProgress()` / `endFirstProgressWindow()` 先按墙钟判定。非流式 body、流式 chunk 和 EOF 先复核 total（可覆盖已触发 first-progress），再清 timer或写客户端。
     - 未派发 total timeout 的 `retry_trigger/retry_delay_ms` 明确保持 `null`；policy 旧 sample 使用派发前捕获的 evidence 上界，不把下一 attempt 日志纳入自身范围。
   - 防回归：
     - E2E 覆盖 standalone BOM 后暂停、ordinary fallback + 尾随 `d`、误标超大 completed 516。
     - 独立 fault gateway 把 45 ms first-progress 与 70 ms total timer 回调延迟到 200 ms；上游分别在 80/100 ms 产生 progress/body，仍必须按墙钟返回对应 502。
     - pending sample 额外断言唯一性、`request_finished_at_ms` 早于第二次上游接收、duration 与 evidence 上界存在；未派发 Retry-After timeout 断言 retry 字段为空。

46. 检查上限必须先于 progress/timeout，测试证据不能依赖预热事件或跨进程毫秒墙钟
   - 现象：
     - “误标首个超大候选”用例默认先生成普通输出，parser 已进入 confirmed SSE，无法证明首个事件超过 `1MiB` 时仍会 fail-closed。
     - 超大候选在同一 chunk 完成边界后可能先被当成普通文本 progress；first-progress 已过期时又可能先走 timeout，绕过专用检查失败收口。
     - timer 回调延迟时，连续 lifecycle/metadata chunk 不会主动复核 first-progress 墙钟，要等有效输出、EOF 或迟到 timer 才超时。
     - JavaScript 字符切分只能覆盖完整 BOM 独立成块，不能覆盖 `EF BB BF` 三个 UTF-8 字节跨网络 chunk。
     - pending sample 测试严格比较 gateway 与假上游两个进程的 `Date.now()`；Windows 实测出现 4ms 回拨，导致因果顺序正确但断言偶发失败。
   - 根因：
     - 测试 fixture 没有关闭默认输出事件；生产分支又把检查上限放在 progress 与 timeout 处理之后。
     - first-progress 的绝对截止时间只在有效 progress/EOF 路径复核，没有覆盖每个已到达的流式 chunk。
     - 字符切分与网络字节切分不是同一层语义；跨进程墙钟也不是单调因果时钟。
   - 处理：
     - 超大候选用例设置 `test_stream_only_completed_event=true`，保证首个且唯一事件就是带 516 的超大 completed。
     - 抽出统一检查上限收口函数，并在 progress/first-progress timeout 之前执行；随后每个 chunk 在 progress 分类前调用 first-progress 墙钟复核。
     - fake upstream 增加 Buffer 字节切分，直接覆盖 BOM 三字节跨 chunk。
     - pending sample 断言增加日志游标，要求 `evidence_log_seq_range.to` 早于本次 `internal_retry` 完成日志；跨进程时间比较只保留 50ms 时钟容差，不放宽样本唯一性、duration 或 evidence 顺序。
   - 防回归：
     - fault gateway 将 200ms first-progress timer 延迟到 500ms，并在超大候选累积到 `1MiB` 时阻塞 230ms，断言检查上限仍先返回 `response-inspection-limit-exceeded`。
     - 47ms first-progress timer 被延迟时，上游 80ms 后连续发送 lifecycle，首个过期 chunk 必须立即返回 502。
     - 修正后 `test-gateway-e2e.mjs` 单轮 GREEN，并连续 3 轮稳定性复跑全部 GREEN；此前五轮稳定性基线也全部 GREEN。

47. 总 deadline 必须覆盖同步处理、真实派发和异常终态，采集/配置比较要按最终事实
   - 现象：
     - pending retry 在 loop 顶部通过 deadline 检查后，header clone 等同步工作仍可跨线，随后错误增加预算、代理总数并真实派发第二次上游请求。
     - 上游 body/chunk 在 deadline 前到达，但 JSON/SSE 解析或结构遍历跨线后仍可写出 200；reader 在 deadline 后异常且 timer 回调被阻塞时会被误记为普通 stream termination。
     - 非流式 observe-only 在客户端写入前先 clone/落盘，导致 `client_*` 与 `response_forwarding_started` 永久为空。
     - Capacity/429 trigger 与最终 outcome 一起延后，Retry-After 等待中断时 trigger 漏计。
     - PowerShell canonical helper 把函数参数里的字符串、数字、布尔当成对象，字符串数组变成 `Length` 对象，标量数组变成 `{}`。
   - 根因：
     - deadline 复核没有紧邻真实 fetch 和不可撤回客户端写入，过度依赖 timer 在同步 JavaScript 执行期间抢占。
     - attempt 计数早于 fetch；observe-only 样本早于 `markReasoningSampleClient*`；策略 trigger/outcome 由一个 helper 同时累加。
     - PowerShell 的参数包装让标量在递归函数里可能命中 `PSCustomObject` 分支，标量判断顺序错误。
   - 处理：
     - 先完成 header/request 准备，再执行 pending/current total deadline 最终闸门；调用 fetch 后才更新预算、total 和 active。
     - 非流式解析/脱敏后、流式解析/结构后、EOF、reader catch 与每次 forwarding 前复核 total；reader catch 同时复核 first-progress。
     - observe-only 样本在 `res.end()` 后完成；策略分类时记 trigger，动作完成时分别记 retry/pass/502。
     - canonical helper 在对象递归前直接返回 `string` 与 CLR `ValueType`，数组继续按原序递归。
   - 防回归：
     - header clone 故障注入只阻塞第二次真实 dispatch 到 deadline 后，断言只发 1 次上游、预算仍为 0、代理总数只加 1。
     - JSON 与完整 SSE payload 解析分别阻塞 100ms，70ms timer 延迟到 200ms；reader 在 100ms 断流，三种路径都必须返回 total-timeout 502。
     - observe-only 断言客户端首写字段；Retry-After 断连断言 trigger+1/retry 不变；Windows launch 断言标量数组 canonical JSON。
     - gateway E2E 连续 3 轮 GREEN，三套生命周期 E2E 全部 GREEN，临时 gateway 进程残留为 0。

48. 未派发 current attempt 不能抢走 pending 终态，首 progress 和最终写入必须绑定真实边界
   - 现象：
     - pending 旧 guard 首次 total 检查尚未过期、current guard 紧接着过期时，旧 sample 丢失，落盘的是 `upstream_fetch_started_at_ms=null` 的伪 attempt 2，inspected 还重复增加。
     - current 首 progress timer 在 header clone 前启动；同步准备跨过首 progress 但未跨 total 时，第二次上游仍被派发并错误返回 first-progress 502。
     - 非流式 Capacity/429 502、策略透传和 reasoning block 在最后一次 total 检查后仍会执行 logger、模型归档、错误体构造或 header copy；同步工作跨线后仍写原策略响应。
     - fetch 被 first-progress abort 后，rejection 直到 total deadline 之后才恢复时，旧代码仍按 first-progress 收口。
     - 续写安全模式的 Capacity/429 pass-through 直接发送原始 `bodyBuffer`，可泄露 `encrypted_content`。
   - 根因：
     - pending 与 current 各自做 deadline 检查，但第二个闸门的 timeout 分支固定绑定 current 局部 sample；current guard 又早于真实 fetch 创建。
     - 非流式多个早退分支没有统一的“同步准备完成 -> 最终墙钟复核 -> 首次 writeHead”不可撤回边界。
     - fetch outcome 先抛 rejection、后检查 total，且策略透传绕过普通非流式脱敏出口。
   - 处理：
     - 第二个 total gate 过期且存在 pending 时，强制用 pending 的 guard、sample、模型和结构收口；current attempt 只有真实 fetch 后才记预算、代理总数和 active。
     - current latency guard 在 header/request 准备完成后创建，首 progress 从真实派发邻近位置开始；请求级 total deadline 仍跨 attempt 不重置。
     - 非流式所有未写终态先完成模型归档、错误体或 header 准备，再紧邻 `writeHead` 复核 total；timeout 写入前清理尚未发送的上游 header，策略 outcome/blocked 只在闸门通过后计数。
     - fetch resolve/reject 以及 catch 都先以 `overrideExisting=true` 复核 total，再复核 first-progress；总 deadline 已过时覆盖较早 phase。
     - Capacity/429 pass-through 在续写安全模式下复用 `stripEncryptedContentFromBodyBuffer()`；none 模式不启用该标志。
   - 防回归：
     - 故障注入让 pending 检查看到 deadline 前 1ms、current 检查看到已过期，断言只落 attempt 1、只发一次上游、预算仍为 0 且 attempt 恒等式成立。
     - 第二次 header clone 阻塞 80ms，first-progress=40ms、total=220ms；正常第二次上游必须返回 200，证明本地准备不消耗首 progress 窗口。
     - Capacity 502、HTTP 429 pass-through 与 reasoning block 分别在最终同步准备中阻塞 100ms，延迟 timer 回调后仍统一返回 total-timeout 502。
     - first-progress=40ms、total=60ms 的 fetch rejection 被阻塞到 80ms，最终只能增加 total timeout；续写 Capacity pass/retry-exhaust 两条路径都不得出现 key 或 secret。
     - lifecycle 反例记录上游 chunk 实际发送时间，硬证明既有 deadline 前 chunk，也有首次跨线的后续 chunk。
     - 2026-07-15 gateway E2E 首轮 GREEN 并连续 3/3 稳定复跑；install-restore、Windows launch、Unix launch、六个 JS syntax、三份 PowerShell AST、完整 diff check 与临时进程 0 残留全部 PASS。

49. total 与 first-progress 的真源必须是首次真实 fetch，语义完成和模型洞察都只能收口一次
   - 现象：
     - 请求级 total 在循环前建立；首次 header clone 跨过极小 deadline 时，上游请求数为 0，但 timeout handler 增加 inspected 并持久化 `upstream_fetch_started_at_ms=null` 的 attempt，破坏计数恒等式。
     - current guard 虽已移到 header clone 后，仍早于最终 total gate 和 fetch；该窄窗口阻塞可派发一个在上游调用前就过期的 first-progress attempt。
     - 非流式 body 与 EOF 事件在 deadline 前到达后，代码先清 first-progress timer，再做 JSON/SSE 语义解析；解析跨线仍返回 200。
     - 流式 `ensureClientHeaders()` 先检查 total、后复制 header；header copy 跨线仍会执行不可撤回 `writeHead(200)`。
     - 非流式终态在 `finalizeModelInsights()` 后跨 total，timeout catch 再提交一次模型洞察，单 attempt 的 local model 与 consistency 计数增加 2。
   - 根因：
     - total 和 attempt guard 的创建点描述“候选 attempt”，没有绑定真实 `fetch()` 派发事实；pending gate 与后续派发时间又使用不同的墙钟采样。
     - first-progress 窗口按“字节到达”提前关闭，而规则定义需要等语义解析确定是否为有效输出。
     - header copy 和模型洞察提交缺少统一幂等/不可撤回边界。
   - 处理：
     - 首次 `upstreamFetchStartedAtMs` 捕获后建立请求级 total；同一时间值传入 `createAttemptLatencyGuard()`，first-progress 绝对截止线固定为 `upstreamFetchStartedAtMs + limit`，timer 只按剩余时间唤醒。
     - pending 的最终 total gate 接受已捕获 `nowMs`，检查通过后立即使用同一时间调用 fetch；首次本地 header 准备不计入上游 total/first-progress。
     - 非流式与 EOF 在 payload 解析、usage/结构累积后，由 `markFirstProgress()` 或 `endFirstProgressWindow()` 按绝对墙钟收口。
     - 流式未写头时先复制可撤回 header，再复核 total，统一 timeout handler 清掉尚未发送的上游 header。
     - 使用 `WeakSet` 按 model context 保证 `finalizeModelInsights()` 每个 attempt 只执行一次。
   - 防回归：
     - 首次 header clone 阻塞 80ms、total=40ms，仍应在真实 fetch 后返回 200，并保持 total/inspected 各 +1；旧实现稳定复现 0 次上游、inspected+1。
     - guard 到 fetch 的 80ms 故障、pending gate 与派发时间分裂故障分别证明首 progress 锚点和单一最终 gate。
     - 非流式 JSON 与 EOF-only completed 事件各阻塞 100ms，必须返回 first-progress 502；流式 header copy 阻塞 100ms 必须在 writeHead 前返回 total 502。
     - Capacity timeout 带 `model=gpt-5.4`，精确断言 local model 和 consistency 只增加 1。
     - lifecycle 样本必须满足 `first_stream_chunk_at_ms - upstream_fetch_started_at_ms < first_progress_timeout_ms`，并最终按 first-progress timeout 收口。
     - 2026-07-15 gateway E2E 首轮 GREEN 并连续 3/3 稳定复跑；三套生命周期 E2E、六个 JS syntax、三份 PowerShell AST、完整 diff check 与临时进程 0 残留全部 PASS。

50. 预期流终止的同步收尾仍必须服从最终 deadline，故障 timer 区间必须按实际剩余时间隔离
   - 现象：
     - `reader.read()` 在 deadline 前抛出 `TypeError("terminated")` 后，首次 total/first-progress 检查通过；模型归档、日志或错误体构造同步跨线时，strict 模式仍返回普通 `gateway_error` termination 502。
     - `none + latency_guard` 在首 progress 前收到 lifecycle 并随后断流；模型归档同步跨过 first-progress 后，旧代码仍 flush 前导块并以 200 正常结束，样本 `timeout_phase=null`。
     - 原 47ms lifecycle 反例偶发在 guard 建立时只剩约 45ms，与前一个已消费的 timer fault bucket 碰撞；timer 抢先触发后，上游没有形成 deadline 后 chunk，测试会非确定性失败。
   - 根因：
     - expected-termination 分支只在同步终态准备前复核 deadline；strict 分支直接 `writeHead(502)`，非 strict header helper 只最终复核 total，没有最终复核 first-progress。
     - timer fault 按配置阈值设计相邻区间，但真实 guard timer 使用 `deadline - Date.now()` 的剩余时间，创建开销会把 47ms 压入 45ms 区间。
   - 处理：
     - reader 终止事实先写入 `upstream_stream_terminated`；模型归档、日志和错误体保持可撤回，strict 写头前按 `total -> first-progress` 最终复核。
     - 非 strict 只在 expected-termination flush 路径启用 first-progress 最终 gate；可撤回 header copy 后、`writeHead` 前复核，避免影响普通流式首写。
     - lifecycle 故障注入最终改用 500ms 阈值和 60 个 lifecycle 事件，并将 `300..500ms` timer 统一延迟到 800ms，避开一次性 bucket 被同值 timer 提前消费。
   - 防回归：
     - 错误体构造阻塞 100ms 必须把 strict termination 收成 `upstream_total_timeout` 502；指定模型归档阻塞 100ms 必须把 lifecycle-only termination 收成 `upstream_first_progress_timeout` 502。
     - 两条 timeout 样本必须保留 `upstream_stream_terminated=true`，并分别落 `total_timeout_returned_502` 与 `first_progress_timeout_returned_502`；500ms 内正常前导断流仍为 200。
     - 2026-07-15 Codex bundled Node gateway E2E 首轮 GREEN、连续 3/3 稳定复跑 GREEN，最终遥测断言补强后再次 GREEN；round-11 扩大到 500ms 后再次首轮 GREEN 与 3/3 稳定复跑 GREEN。install-restore、Windows launch、Unix launch、六个 JS syntax、三份 PowerShell AST、完整 diff check 与临时进程 0 残留均通过。

51. 客户端首写采集必须取真实写入时刻，不能复用 header copy 前的缓冲时间
   - 现象：
     - `flushBufferedChunksToClient(Date.now())` 在 `ensureClientHeaders()` 前捕获时间；同步 header copy 较慢时，`markReasoningSampleClientWrite()` 会把这个旧值写成 `client_first_write_at_ms`。
     - 两名独立 reviewer 均确认该路径可产生 `client_first_write_at_ms < client_headers_sent_at_ms`，虽不改变 HTTP 行为，却会低估首写耗时并污染后续时序分析。
   - 根因：
     - 同一个 timestamp 参数同时承担“上游 chunk 处理时刻”和“客户端真实写入时刻”；前者应保存在 `first_stream_chunk_at_ms/final_chunk_at_ms`，后者必须由客户端写边界单独采样。
   - 处理：
     - `writeClientChunk()` 在 `ensureClientHeaders()` 返回后调用无显式时间参数的 `markReasoningSampleClientWrite()`，由它紧邻 `res.write()` 现取 `Date.now()`。
     - `flushBufferedChunksToClient()` 不再接收或传播旧 timestamp；普通直写、首 progress flush、缓冲上限 flush 和 expected-termination flush 共用同一真实写边界。
   - 防回归：
     - fake upstream 为 termination 响应附加专用测试 header；fault preload 在 `copyHeadersToClient()` 阻塞 100ms，并断言响应仍为 200、阻塞真实发生、`client_headers_sent_at_ms <= client_first_write_at_ms`。
     - RED 精确复现 header 在 `1784095029696ms` 发送、首写却记录为 `1784095029596ms`；GREEN 后完整 gateway E2E 首轮通过并连续 3/3 稳定复跑。
     - 2026-07-15 install-restore、Windows launch、Unix launch、六个 JS syntax、三份 PowerShell AST、完整 diff check 与临时进程 0 残留全部通过。

52. grid 的 auto minimum 会让宽内容撑开移动端整页，裸 `fr` 不能保证轨道可收缩
   - 现象：
     - 实时请求链接加入宽表格所在管理页后，375px 移动视口的整页宽度可被桌面表格撑到约 1280px；链接列表自身设置换行仍不能阻止页面横向溢出。
   - 根因：
     - `.grid` 使用裸 `1fr` / `1.1fr 0.9fr`。CSS Grid 轨道的默认 auto minimum 会继承子项的最小内容宽度，宽表格先撑开 grid track，再撑开页面；问题不在请求链接节点本身。
   - 处理：
     - 单列改为 `minmax(0, 1fr)`，双列改为 `minmax(0, 1.1fr) minmax(0, 0.9fr)`；请求链接 URL 同时保持 `min-width: 0` 和 `overflow-wrap: anywhere`。
   - 防回归：
     - `test/test-request-links.mjs` 断言两组 `minmax(0, ...)` 样式标记，并通过独立临时目录、动态端口或固定隔离端口运行。
     - 独立可见浏览器验收（不由 Node 测试替代）在 375px 视口断言 `clientWidth=375`、`scrollWidth=375`，请求列表和 URL 节点无横向溢出；桌面视口同样保持 `clientWidth === scrollWidth`。
     - 回归命令：`node .\test\test-request-links.mjs`；不得使用正在承载真实请求的 `4610`。

53. 请求详情的 Token 口径必须区分总输入、缓存读取与缓存创建，正文格式化不能只覆盖普通 JSON
   - 现象：
     - Chat Completions 返回标准 `usage.prompt_tokens` 时，请求详情的缓存输入可见，但输入总量显示未知。
     - 详情把 `cached_input_tokens` 与 input 并列展示却没有说明它是输入子集，容易被误解为已从输入扣除；上游提供缓存创建 usage 时也没有独立字段。
     - SSE 返回正文的 `data: {...}` 保持单行，详情中的 `max` 推理强度被翻译为“最大”，Token 字段仍混用“令牌”。
     - 一个合法 SSE 事件如果把 JSON 拆到多条连续的 `data:` 行，详情预览仍逐行显示原始片段，未能格式化完整 JSON。
   - 根因：
     - 输入指针只覆盖 Responses 的 `input_tokens`，遗漏 Chat Completions 的 `prompt_tokens`；缓存创建字段没有进入 sample、attempt 和外层汇总。
     - 正文预览仅在服务端对完整 `application/json` 格式化，管理页没有对 SSE data JSON 做展示层处理。
   - 处理：
     - 输入解析同时支持 `input_tokens` 与 `prompt_tokens`；新增 `cache_creation_input_tokens` 独立提取、attempt 保存和外层累计，缓存读取/创建均不重复计入总 Token。
     - 推理 Token 按上游 `reasoning_tokens` 展示并视为输出 Token 的子集；缺失 total 时只按 input + output 回退，后续无 usage 的 SSE 事件不得把 reasoning 再加一次。
     - 详情明确显示“输入 Token（含缓存）”“缓存输入 Token（输入子集）”“缓存创建 Token”“推理 Token（上游 usage）”，推理强度保持英文枚举。
     - 管理页只在 `pre.textContent` 写入前格式化普通 JSON 与 SSE `data:` JSON；按空行划分 SSE event，将同一 event 中连续的 `data:` 行用换行合并后再解析并缩进，解析失败或 `[DONE]` 回退原文，不改写管理 API 的正文数据。
   - 防回归：
     - `test/test-request-links.mjs` 使用 Chat usage、缓存创建、普通 JSON、SSE 和 `max` 夹具，先在 `prompt_tokens` 断言 RED，再实现后 GREEN。
     - 同一测试补充单行与多行 SSE `data:` JSON 事件，确认 `event:`、格式化后的 `data:` 行和 `[DONE]` 均保留；多行事件先在旧逐行解析逻辑下稳定复现 RED。
     - 测试继续使用动态端口，并校验 health `process_id` 属于本次 gateway 子进程；回归命令为 `node .\test\test-request-links.mjs`。
   - 历史说明：后续 UI 展示口径经用户反馈调整，现行行为见第 58 条；本条保留当时决策，不作为当前 UI 契约。

54. 502/503 上游不可用与通用 4xx/5xx 必须使用独立可选预算
   - 现象：
     - `503 {error.type=api_error,message=Service temporarily unavailable}` 与 `502 {error.type=upstream_error,message=Upstream service temporarily unavailable}` 需要统一归为上游不可用；通用 4xx/5xx 需要可配置重试，但不能改变 Capacity、429 的既有优先级。
     - `Selected model is at capacity. Please try a different model.` 以及结构化 `server_overloaded` 失败仍需保持默认内部重新请求语义；本 gateway 只对 HTTP 响应正文中的 Capacity 文案做策略分类。
   - 根因：
     - 原分类器只有 Capacity 和 429，普通 502/503 直接旁路；所有可重试策略又共用 `guard_retry_attempts`，无法表达状态码策略的独立开关、次数和固定间隔。
   - 处理：
     - 分类顺序固定为 Capacity -> 指定上游不可用 -> 429 -> 通用 4xx -> 通用 5xx；新增 `upstream_unavailable_retry`、`http_4xx_retry`、`http_5xx_retry`，默认关闭，默认值为 `max_retries=3, interval_ms=1000`。
     - 新三组策略各自维护追加 dispatch 计数，耗尽后原样透传最后一次上游响应；等待阶段复核总 deadline 和客户端断连。旧 reasoning/续写/Capacity/429/timeout 继续使用 `guard_retry_attempts`。
     - Node 管理核心、Windows PowerShell 首次安装/复用、Unix wrapper 及 `config.example.json` 均补齐字段，旧配置缺字段时补默认且保留已有自定义值。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node .\scripts\test-launch-ui.mjs`
     - `node .\scripts\test-launch-ui-unix.mjs`
     - 上述测试均使用临时目录和动态端口，未访问真实 `127.0.0.1:4610`。

55. 请求三表必须以最终客户端 HTTP 判定成功，并在滚动上限内优先保留活跃条目
   - 现象：
     - 重试耗尽后原样透传 429 时，前端虽能把条目放进失败表，详情状态仍显示“已请求完毕”。
     - 一个旧长请求后面出现 100 条已完成请求时，长请求会被滚动上限淘汰；较小 `limit` 也可能只返回最新终态，导致“正在请求”为空而当前并发大于 0。
   - 根因：
     - 后端只按 `final_action` 判断 failed，没有把最终客户端 HTTP 作为终态事实；存储淘汰和 API `slice(-limit)` 又只按 seq，不区分活跃与终态。
   - 处理：
     - 只有最终客户端 HTTP 2xx/3xx 且动作非失败时记录 `completed`，HTTP `>=400`、缺失状态或失败动作统一记录 `failed`。
     - 100 条硬上限内优先淘汰最旧终态；API 在 `limit` 内先选择 `preparing/running`，再以最新终态补足并恢复 seq 顺序。
   - 防回归：
     - `test/test-request-links.mjs` 覆盖两次 429 后透传仍为 failed，以及旧长请求经过 100 条终态请求后在默认上限和 `limit=7` 下仍可见。
     - 回归命令：`node .\test\test-request-links.mjs`；测试必须使用动态隔离端口并拒绝 `4610`。

56. 状态策略的精确分类、预算样本和派发前断连必须按真实事实收口
   - 现象：
     - 指定上游不可用会把大小写或首尾空白不同的 `error.type/message` 也归入专属策略，抢先跳过通用 5xx。
     - Windows 迁移脚本可写入超过 JavaScript 安全整数上限的 `max_retries`，随后 gateway 严格加载失败。
     - Unix 迁移会把字符串 `"7.0"` / `"1e3"` 接受为整数，Windows 则回退默认，同一旧配置在不同平台产生不同策略。
     - 独立 5xx 重试后再触发首 progress timeout 时，analytics 把外层 attempt index 误记成已使用的 guard 预算。
     - 状态策略的固定等待完成后才捕获旧 attempt 的结束时间和日志上界，导致 `interval_ms` 被计入旧 attempt duration/TPS，并混入等待期间的并发日志。
     - 客户端在请求体读取完成、但本地模型配置仍在读取时断连，上游实际收到 0 次请求，请求链接却出现 1 个 attempt，代理总数和 active 也会短暂增加。
   - 根因：
     - 502/503 正文分类在比较前执行了 `trim().toLowerCase()`；PowerShell 归一化只检查 `[long]` 与非负，没有对齐 `Number.isSafeInteger`。
     - Node 生命周期归一化直接使用 `Number(value)`，比 PowerShell `[long]::TryParse` 和 gateway 配置校验更宽松。
     - attempt 样本默认沿用总外层序号，真实派发后没有用当前 guard 状态覆盖 `retry_budget_used`。
     - 状态策略先等待再构造 `pendingRetryDispatch`，把 retry 决策时间错误延后到等待结束。
     - while 入口只保护状态策略 pending retry，初始请求和其它 retry 在 signal 已取消时仍调用已 aborted 的 `fetch()`，随后无条件登记 attempt 和指标。
   - 处理：
     - 指定 502/503 只按状态码、`error.type` 和文案的字面值精确匹配；近似值落入后续通用 5xx。
     - PowerShell `max_retries` 迁移限制为 `0..9007199254740991`，非法子字段逐项回退默认并保留其它合法自定义值。
     - Node 与 PowerShell 的数值字符串迁移统一只接受普通十进制整数形式；指数、小数和其它非规范形式逐字段回退默认。
     - 每次真实派发并更新 guard 状态后同步写入样本预算；状态策略命中仍覆盖为该分类自己的独立预算。
     - 状态策略在固定等待前捕获旧 attempt 的结束时间与日志上界；等待只存在于相邻 attempt 之间，不污染旧 attempt duration/TPS 和 evidence 范围。
     - attempt 创建前和紧邻 fetch 前统一复核客户端断连；未派发初始请求只收口 `client_disconnected` 样本和请求链接，不增加代理总数、active、attempt、retry 或预算。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\test\test-pre-dispatch-client-disconnect.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - 测试均使用独立临时目录和动态端口，不访问真实 `127.0.0.1:4610`。

57. request-links HOLD 夹具必须允许 stop 提前到达，关键等待和 PASS 输出必须有真实终态
   - 现象：
     - HOLD stop 在浏览器夹具就绪前到达时会先返回 200，但当时释放回调仍为空；后续测试永远等待且无法进入 `finally`。
     - 假上游未收到运行中或恢复轮请求时，两个 fixture Promise 没有超时；`PASS` 又在 HOLD 等待和资源清理前输出，可能出现文本成功但进程仍挂起。
     - status/logs 管理路由只断言 HTTP 200，假上游的通用 200 fallback 可能掩盖路由误入代理链。
   - 根因：
     - stop 只尝试调用当下存在的 callback，没有保存 pending stop；关键 Promise、管理 fetch 和暂停响应缺少统一的有限等待与异常收口。
     - PASS 表示主断言执行到某个中间位置，而不是 HOLD 释放和最终断言已经完成。
   - 处理：
     - stop 改为幂等闩锁；无论先于还是晚于 HOLD callback 到达，callback 安装时都会补执行释放。
     - stop 控制地址改为假上游的动态隔离端口，不再经过被测 gateway，避免控制请求污染请求链接序号和三表断言。
     - 管理 fetch、上游到达、恢复轮和长请求增加超时；暂停响应补 `aborted/error/close` 收口；status/logs 同时校验 `ok` 与关键 payload 结构。
     - `PASS` 移到 HOLD 释放、最终响应断言完成之后；`READY` 继续表示可以开始可见浏览器验收。
   - 防回归：
     - 当前 Node 与 Node 18 分别执行 `node .\test\test-request-links.mjs` 并通过动态端口。
     - HOLD 正常路径在 `READY` 后调用 stop，确认输出顺序为 `READY -> PASS`、退出码为 0、进程与临时目录均清理。
     - HOLD 提前 stop 路径同时设置 `REQUEST_LINKS_TEST_HOLD=1` 与 `REQUEST_LINKS_TEST_STOP_BEFORE_READY=1`，在两个释放 callback 安装前经假上游动态控制端口调用 stop，确认后续仍输出 `READY -> PASS` 并清理资源；不得使用真实 `4610`。

58. 请求三表的展示口径和列结构必须由同一渲染函数统一维护
   - 现象：
     - 列表把包含缓存的总输入直接显示为“输入”，同时又单列缓存输入，阅读时容易把缓存部分重复理解为新增输入。
     - 缺失的缓存创建等 Token 字段仍显示 `-`，全部缺失时显示“未知”；客户端和上游状态码挤在一段斜杠文本中。
     - 三张表的状态列位于请求前，URL 又位于 method/时间下方，表头文字没有在网格列内居中。
   - 根因：
     - UI 直接复用 API 的总输入字段，没有单独定义非缓存输入展示值；Token 摘要使用固定字符串模板，不能按字段存在性动态拼接。
     - HTTP 列复用详情文本格式化函数，无法分别表达客户端和上游标签；桌面、1100px 与 620px 网格仍依赖旧 DOM 顺序。
   - 处理：
     - 管理 API 继续保留上游总输入事实，列表和详情仅在显示层使用 `max(0, input_tokens - cached_input_tokens)`；输入不存在时不伪造输入值。
     - Token 摘要只拼接有效非负整数字段，缺失子字段不输出占位段，全部缺失时保留空网格位置且不显示标签或“未知”。
     - 三张表共用“请求 / 状态 / 拦截 / 状态码 / 尝试 / Token 明细 / 输出速率 / 耗时”顺序；URL 在上，method/时间在下，表头居中。客户端和上游 HTTP 由 `textContent` 创建两个独立圆角标签。
   - 防回归：
     - `test/test-request-links.mjs` 先断言旧输入总量、固定 `-` 段、单 HTTP 文本和旧列顺序为 RED，再验证输入扣减、动态 Token 段、双标签、安全 DOM sink、三份相同表头和详情新文案。
     - 回归与可见浏览器夹具都使用独立临时目录和动态隔离端口；不得访问或替换真实 `127.0.0.1:4610`。

59. 请求表并发不能混用 status 的上游 attempt active 指标
   - 现象：
     - 请求表显示“正在请求 3 条”，标题旁却显示“当前并发 17”；实时 status 快照中的 active 路径包含长期未结束的 `/models` attempt，而当前 request-links 快照只有少量 active 外层请求。
   - 根因：
     - 三表按 request-links 的外层请求生命周期分组，“当前并发”却由独立 status 轮询写入 `active_proxy_request_count`。该指标按真实上游 attempt 维护，旁路请求没有默认超时，retry 等待也保留 active；两种统计层级和轮询时序都不同。
   - 处理：
     - `fillMetrics()` 不再写请求表并发；`renderRequestLinks()` 使用同一快照中 active 分组条数，同时更新“正在请求”和“当前并发”。status attempt 指标继续用于运行统计脚注，不改变底层统计恒等式。
   - 防回归：
     - `test/test-request-links.mjs` 先断言请求表并发必须由 `requestLinkGroups.active.entries.length` 写入为 RED，再验证旧 `activeProxyRequestCount` 写入路径已移除。
     - 回归使用动态隔离端口并拒绝 `4610`；真实运行实例未经明确允许不得重启或替换。

60. 请求详情轮询重建 DOM 时必须保留正文查看器滚动位置
   - 现象：
     - 用户在请求内容或返回内容中向下滚动后，页面约每 2 秒自动跳回查看器顶部，无法连续检查长 JSON 或 SSE 正文。
     - 三张请求列表、详情字段和 attempt 明细的短状态值混用纯文本与斜杠拼接，难以快速区分成功、失败、等待和 Token 子项。
   - 根因：
     - `loadRequestLinks()` 在详情 dialog 打开时周期性刷新当前请求，`renderRequestLinkDetail()` 每次先清空详情容器再创建新的 `<pre>`；旧节点的 `scrollTop` / `scrollLeft` 随节点销毁而丢失。
     - Token 和 HTTP 只在部分列表位置使用结构化 DOM，详情与 attempt 表仍把多个字段先拼成字符串，无法对每个值独立应用语义标签。
   - 处理：
     - 请求、返回和 attempt 滚动容器使用稳定角色键；同一详情重绘前捕获外层及子容器位置，全部新节点建立后按键恢复。首次打开另一条请求仍先进入 loading 并从顶部开始。
     - 三张列表共用逐字段 Token 标签和纵向 HTTP 标签；详情与 attempt 复用安全 `textContent` 标签构造器，成功/失败/等待分别使用绿/红/黄语义，输出速率统一显示为 `t/s`。
     - 普通 JSON 继续缩进格式化；即使响应缺少标准 `text/event-stream` 内容类型，只要正文具有 SSE `event:` / `data:` 结构，也格式化其中可解析的 `data:` JSON。
   - 防回归：
     - `node .\test\test-request-links.mjs`
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\test\test-pre-dispatch-client-disconnect.mjs`
     - 测试使用独立临时目录和动态端口，并校验滚动恢复发生在具有相同稳定键的新建节点上；不得重启或替换真实 `127.0.0.1:4610`。

61. 错误重试策略的 UI、分类器和预算必须只有一个一致真源
   - 现象：
     - 管理页已经开启 5xx 重试，但非固定英文正文的 HTTP 503 仍显示“未拦截”；Capacity/429 的旧动作下拉与新增开关同时存在，用户无法判断哪组配置生效。
     - HTTP 200 JSON/SSE 中携带结构化 `error.message` 时，单看 4xx/5xx 状态策略无法覆盖；实际 Capacity 还可能表现为 `response.failed` 或兼容 `task_complete`，不能假定总是 HTTP 503 JSON。
   - 根因：
     - 属于跨层契约与隐式假设问题：分类器把 502/503 绑定到两段固定英文正文，Capacity/429 又保留旧动作模型并共用 guard 预算；UI、配置迁移、运行时分类和测试没有统一成同一张优先级表。
     - 先只增加通用 4xx/5xx 开关仍不完整：固定正文匹配会抢占或漏掉 502/503，结构化 SSE/JSON 错误也没有最后兜底。
   - 处理：
     - 管理页收敛为 Capacity、HTTP 429、HTTP 502/503、其它 4xx、其它 5xx、`error.message` 六组；每组仅包含 `enabled`、`max_retries`、`interval_ms`，旧动作控件隐藏并只保留兼容读取。
     - 分类顺序固定为 Capacity -> HTTP 429 -> HTTP 502/503 -> 其它 4xx -> 其它 5xx -> 结构化 `error.message`。非 Capacity 的 502/503 只按状态码；4xx 排除 429，5xx 排除 502/503。
     - 六组分别使用独立预算，不消耗 `guard_retry_attempts`；耗尽后原样透传最后一次上游响应。`error.message` 只读取受支持 JSON/SSE 结构，已向客户端写出有效流式内容后禁止重放。
     - 首次安装、Windows/Unix 复用迁移、配置 API、状态摘要、metrics 与 request-links 同步六组对象；旧 Capacity/429 动作只有在缺少新对象时才迁移。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node .\scripts\test-launch-ui.mjs`
     - `node .\scripts\test-launch-ui-unix.mjs`
     - 可见 UI 验收必须使用独立临时目录和动态端口，断言正好六个 switch、旧动作下拉不可见、开关启用后数字输入可编辑、保存摘要更新且 console 无异常；未经允许不得重启或替换真实 `127.0.0.1:4610`。

62. 六组策略的默认值、旧 502 终态和 Windows 迁移必须跨重启一致
   - 现象：
     - 有效稀疏配置完全省略新旧 Capacity/429 字段时，状态接口返回 `interval_ms=0`，HTTP 429 还继承 `guard_retry_attempts=5`，与声明默认的 `3/1000ms` 不同。
     - 旧 API 保存 `return_502` 或 `retry_then_502` 后当前进程立即生效，但 gateway 重启后静默退化为透传或耗尽后透传。
     - Windows 直接安装旧配置时，`guard_retry_attempts=3000000000` 在迁移六组对象前因 Int32 转换溢出而失败。
   - 根因：
     - runtime loader 只判断新对象是否存在，没有判断旧字段是否真实存在，导致“完全缺失”也进入 `interval_ms=0` 的旧迁移分支。
     - 新对象加载后通过只能表达透传终态的简化映射覆盖旧动作，丢失了 502 耗尽语义。
     - PowerShell install 使用 `[int]` 强制转换旧 guard 预算，而其它 Node/PowerShell 规范化路径按 JavaScript 安全整数处理。
   - 处理：
     - 新旧字段全部缺失时直接规范化为声明默认对象；只有检测到显式旧字段时才执行旧动作迁移。
     - 新对象继续决定是否重试、次数和间隔，旧动作只决定耗尽后透传或返回 502；旧 API 写盘后重启保持完整终态语义，新 UI 保存仍归一为耗尽透传。
     - Windows install 改用统一安全整数规范化，旧预算迁移不再受 Int32 限制。
     - 管理页专项测试直接执行内嵌脚本相关函数，覆盖六个 switch、关闭禁用、嵌套 payload、服务端回填和摘要，不再只检查静态 ID。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - 两项均使用独立临时目录和动态端口；测试后确认无临时 gateway 进程，真实 `127.0.0.1:4610` 保持不动。

63. transport `fetch failed` 不得在单个 attempt 内隐藏固定物理补偿
   - 现象：
     - 即使“HTTP 502/503 上游不可用”策略已经关闭，普通代理首次出现 `TypeError("fetch failed")` 仍会立即再次请求上游；请求详情只显示一个 attempt，配置次数、间隔和开关均未控制这次重放。
     - `POST /responses` 等请求可能已经到达上游，隐藏重放存在重复推理、重复副作用或重复计费风险；列表外旁路路径和主动探针也复用了同一行为。
     - 删除隐藏补偿后，如果同时启用首 progress 超时且 transport 重试间隔大于首 progress 阈值，已经失败的 attempt 仍会被旧 timer 中断，客户端请求可能一直停在 `running/pending`。
   - 根因：
     - `fetchUpstreamWithRetry()` 在底层固定 `maxAttempts=2`，第二次真实 `fetch` 发生在策略分类、预算和 request-link/metrics attempt 之外。
     - transport 没有 `Response`，不能伪造 HTTP 503 交给响应分类器，否则会错误增加 inspected 并伪造 `upstream_http_status`。
     - transport `fetch` 结束后没有关闭该 attempt 的首 progress 窗口；timer 中断策略等待后，timeout handler 返回的 retry 意图未被 transport 分支继续派发，导致请求没有终态。
   - 处理：
     - 删除固定 helper，普通代理和主动探针的一次逻辑派发都只执行一次真实 `fetch`。
     - 命中 `endpoints` 的 `TypeError("fetch failed")` 复用 `upstream_unavailable_retry.enabled/max_retries/interval_ms`；每次真实派发形成独立 attempt，transport attempt 归入 failed 且 `upstream_http_status=null`。
     - 策略关闭、耗尽、路径不适用或重试间隔无法落在剩余 total deadline 内时，不再派发并返回稳定 `502/upstream_error/upstream_fetch_failed`。等待中客户端断连不得增加 retry 或伪造下一 attempt。
     - transport attempt 结束时先按绝对时间复核 total/first-progress deadline；尚未超时时立即关闭该 attempt 的首 progress 窗口，并把 transport failure 标记贯穿 pending timeout、客户端断连和计数收口，避免误记 inspected 或误消耗 guard retry。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\test\test-request-links.mjs`
     - `node --check .\gateway.mjs`
     - 测试覆盖策略关闭、1 次/2 次配置重试、耗尽、列表外路径、固定间隔、等待中断连、deadline 拒绝派发、首 progress 窗口不得中断 transport 等待、attempt 详情和计数恒等式；全部使用动态端口，不接触真实 `127.0.0.1:4610`。

64. 六组错误策略的新默认必须同时覆盖声明对象、兼容动作和安装复用
   - 现象：
     - 管理页需要默认显示六组策略全部开启；前五组为 `36000` 次、`10000ms`，`error.message` 兜底为 `10` 次、`10000ms`。
     - 只改 retry 对象时，稀疏配置虽然在状态接口显示 HTTP 429 已开启，分类器仍可能被旧 `http_429_action=pass_through` 覆盖，实际不重试。
   - 根因：
     - 运行时、内嵌管理页、Node/PowerShell 安装器、示例配置分别维护默认值；旧 Capacity/429 动作还会参与分类和迁移。
     - Node/PowerShell 复用路径若先补旧字段再判断其是否存在，会把“新旧字段全部缺失”误判为旧配置，生成 `guard_retry_attempts/0ms` 策略。
   - 处理：
     - 六组声明默认、UI 回退、安装器和示例配置统一为目标矩阵；无显式旧字段时 HTTP 429 兼容动作改为 `retry_then_pass_through`。
     - 复用迁移在补字段前记录新对象与旧字段是否真实存在；只有显式旧字段才沿用旧 guard 预算和 `0ms`，完全缺失时使用声明默认对象。
     - 已有合法六组对象和显式旧动作继续保留，不用默认值覆盖用户配置。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node .\scripts\test-launch-ui.mjs`
     - `node .\scripts\test-launch-ui-unix.mjs`
     - 测试使用临时目录与动态端口；全量 E2E 的通用夹具显式关闭六组策略，避免默认 `10000ms` 等待污染非默认场景；不得访问或重启真实 `127.0.0.1:4610`。

65. 六组错误策略的默认重试间隔调整为 30 秒
   - 变更：
     - 六组策略的开关和重试次数保持不变，声明默认间隔由 `10000ms` 调整为 `30000ms`。
     - 已有配置中的合法显式间隔继续保留；显式旧 Capacity/429 字段迁移得到的 `interval_ms=0` 语义不变。
   - 处理：
     - 同步运行时声明、管理页缺失字段回退、Node/PowerShell 安装与复用、示例配置、当前文档和默认值断言。
     - 测试中的健康等待、进程回收、正文长度以及用户自定义 `10000` 不属于默认重试间隔，不做机械替换。
   - 防回归：
     - `node .\test\test-upstream-error-policy.mjs`
     - `node .\test\test-install-restore.mjs`
     - `node .\test\test-launch-ui.mjs`
     - `node .\test\test-launch-ui-unix.mjs`
     - 测试使用临时目录与动态端口，不得访问或重启真实 `127.0.0.1:4610`。

66. 拦截错误快照必须同时约束滚动时间、启动载入和普通停止边界
   - 现象：
     - 长时间没有新错误时，记录可能在进程内跨过 7 天边界；如果只在启动和新增时裁剪，管理 API 会继续暴露过期数据。
     - 未来时间记录可能长期排在最前并挤占 2000 条配额；路径级 `stat()` 后再整文件 `readFile()` 也允许本地并发写者在检查后替换或增大快照。
     - 普通受管 stop 若在 `pending_write=true` 时立即终止，最后一个正常 generation 可能与异常掉电一样丢失。
   - 根因：
     - 保留期原先缺少查询时滚动触发和未来时间上界；载入门槛若只依赖两次独立路径解析，不是原始输入硬上限。
     - store 采用内存先行的异步写入队列，而 Node/PowerShell stop 需要显式等待管理 API 报告写入完成。
   - 处理：
     - 启动、record/update 和每次错误 API 查询前统一按 `[now-7d, now+5min]` 裁剪，再仅保留最新 2000 条；查询发现裁剪时立即更新内存并异步发布新快照。
     - 启动使用同一 `FileHandle` 最多读取 `16 MiB+1` 字节，原始输入超过 16 MiB 或 JSON 中原始 records 超过 4000 条时，以空 degraded store 继续启动并记录稳定告警。
     - Node 与 PowerShell 普通 stop 在验证 PID 身份后最多等待 2500ms，轮询 `pending_write=false`；degraded、接口不可用、响应非法或超时后仍按 best-effort 停止，异常终止不承诺零丢失。
   - 防回归：
     - `node .\test\test-request-error-persistence.mjs`
     - `node .\scripts\test-install-restore.mjs`
     - `node .\test\test-root-gateway-control.mjs`
     - PowerShell AST 对当前实际存在的已跟踪 `.ps1` 全部解析；测试均使用临时状态目录和动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

67. request-link 的“传输结束”和“预览完整”必须分开表达
   - 现象：
     - 大型请求/响应详情会同时显示“内容已完整接收”和“内容已截断”，用户无法判断是查看器滚动、传输异常还是后端确实只保留了前缀。
     - 管理页另有 `1-100` 显示数量输入，即使用户希望查看全部当前记录，仍需要维护一份浏览器本地偏好。
   - 根因：
     - `complete` 表示请求体已经读完或响应已经结束，不表示 `text` 包含全部正文；正文预览另受每侧 `64 KiB` 上限约束。
     - 页面只显示 `byte_length`，没有把 API 已返回的 `captured_bytes` 与原始总字节数并列展示。
   - 处理：
     - 截断正文显示“已保留 N / 原始 M 字节”，生命周期改为“传输已结束 / 传输尚未结束”，允许与“内容已截断”同时出现且语义不冲突。
     - 移除管理页显示条数控件、本地偏好和 UI `limit` 查询；页面始终展示进程内当前保留的全部记录。服务端仍维持 100 条有界环形列表和兼容 `limit` API，避免无界内存增长并保留其它调用方契约。
   - 防回归：
     - `node .\test\test-request-links.mjs`
     - 测试使用临时目录和动态端口，断言截断字节计数、页面无显示条数控件/偏好/`limit` 查询，并拒绝访问真实 `127.0.0.1:4610`。

68. 内嵌管理页脚本中的正则反斜杠必须经过外层模板转义
   - 现象：
     - 拦截报错表的“查看返回”按钮无法打开数字索引对应的返回内容。
     - `gateway.mjs` 源码看似使用 `/^\d+$/`，但生成到浏览器的脚本实际变成 `/^d+$/`，所有数字索引都会校验失败。
   - 根因：
     - `buildManagementHtml()` 使用模板字符串生成浏览器脚本；模板内单个反斜杠会先被 Node 解析，不能原样保留到生成结果。
   - 处理：
     - 模板源码写为 `/^\\d+$/`，确保最终浏览器脚本得到 `/^\d+$/`。
   - 防回归：
     - `node .\test\test-request-links.mjs`
      - 测试必须检查生成后的内嵌脚本，而不是只检查 `gateway.mjs` 源文本；测试使用临时目录和动态端口，不访问真实 `127.0.0.1:4610`。

69. 拦截报错的错误正文预览必须按实际协议类型和当前快照定位
   - 现象：
     - 流式 `response.failed` 的真实上游错误预览使用 `text/event-stream`，若测试只接受 `application/json` 会把有效 SSE 预览误判为失败。
     - 组内“查看返回”若只依赖 request-link 序号，重启后序号复用或 100 条环形淘汰会展示错误内容；若不保留当前 API 快照，刷新后的旧 DOM 也无法可靠定位 record。
   - 根因：
     - 非流式策略错误和流式 SSE 策略错误的内容类型不同，但二者都属于 gateway 已接管的上游错误正文。
     - request-link 仅为进程内、可淘汰的实时索引，不能充当 7 天持久化拦截错误的稳定内容引用。
   - 处理：
     - 仅在真实 fetch 已开始且 `blocked_by_gateway=true` 的策略错误中持久化最多 `64 KiB` 的 `upstream_error_content`；保留 JSON/SSE 内容类型、总字节数、截断、传输结束和未脱敏标记。
     - 管理页刷新时缓存本次 `groups`，每行保存稳定 group key 与记录索引；点击只在行仍属于列表、索引为十进制安全整数且对应 record 确有预览时打开现有详情 dialog。
   - 防回归：
     - `node .\test\test-request-links.mjs`
     - `node .\test\test-request-error-persistence.mjs`
     - 测试与浏览器验收均使用临时状态目录和动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

70. 上游错误正文预览不得随 analytics attempt sample 扩散
   - 现象：
     - `upstream_error_content` 通过共用 reasoning sample 进入 `recent_samples` 和 `reasoning-behavior-YYYY-MM-DD.json`，使本应仅用于拦截错误查看的未脱敏正文扩大到 analytics 与导出链路。
   - 根因：
     - attempt 收口先 clone 完整 sample，再同时交给 request-link、拦截错误 store 和 analytics 缓冲；新增预览字段未在 analytics 投影处显式排除。
   - 处理：
     - `recordReasoningBehaviorSample()` 在 clone 前单独保留受限预览，仅将其传给独立拦截错误 store；`clonePlainSample()` 对 analytics/recent sample 固定投影为 `upstream_error_content: null`。
   - 防回归：
     - `node .\test\test-request-error-persistence.mjs`
     - 解析临时状态目录中的 `reasoning-behavior-*.json`，断言每条 `samples[].upstream_error_content` 均为空；测试使用动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

### 2026-06-26 实测证据

- 假上游 E2E
  - `test-gateway-e2e.ps1` 通过
  - 已验证 root 路径和 `/v1` 路径都能区分 `516` 与 `128`
- 安装/恢复闭环
  - `test-install-restore.ps1` 通过
  - 已验证 UI 页面、状态接口、日志接口、516 统计、热更新配置、UI 恢复闭环
- 一键启动入口
  - `test-launch-ui.ps1` 通过
  - 已验证首次启动自动安装、再次启动自动复用、UI 页面可达、默认 `516 -> 502` 规则仍生效
- Unix shell 入口
  - `test-launch-ui-unix.ps1` 通过
  - 已验证 `.sh` 入口能完成启动、透传、恢复闭环
- Bash 默认入口实机验证
  - `bash ./scripts/launch-ui.sh --no-open` 通过
  - 输出 `mode=reuse`
  - `GET /__codex_retry_gateway/health` 返回 `200`
  - `GET /__codex_retry_gateway/ui` 返回 `200`
  - `GET /v1/models` 返回 `200`，并继续透传到真实上游
- Bash 入口后的 `codex exec` 实机验证
  - 命令退出码 `0`
  - 最后一条消息文件返回 `OK`
- 当前真实 provider
  - 当前 Codex 配置里的 `base_url` 已可切到 `http://127.0.0.1:4610`
  - 当前 gateway 运行配置里的 `upstream_base_url` 会指向用户自己的真实上游
  - `GET /__codex_retry_gateway/health` 返回 `ok=true`
  - `GET /v1/models` 已经经本地 gateway 成功透传到真实上游
  - `GET /__codex_retry_gateway/ui` 已实机打开，页面显示当前 upstream、provider、config 路径和 516 规则
- 真实 `codex exec`
  - gateway 停止时，CLI 真实提示：
    - `url: http://127.0.0.1:4610/responses`
    - 并自动进入 `Reconnecting...`
  - gateway 恢复后，`codex exec` 在临时目录再次成功返回 `OK`
## 2026-08-13 审计观测在磁盘故障时不能形成紧密重试或无界日志队列

### 现象

- audit 模式的 analytics 目录不可写时，关闭流程若在有限预算内反复强制刷盘，会对同一立即失败的 I/O 持续重试。
- 日志归档若仅按 `gateway.log.` 前缀清理，可能误删用户手工创建的同前缀备份；慢盘也可能让每条日志闭包持续堆入内存。

### 根因与处理

- 关闭刷盘改为每个已经待写的 analytics / 拦截错误批次只尝试一次，并只等待到统一关闭 deadline；正常运行时仍保留指数退避重试。
- 归档清理只匹配 gateway 自己的 `时间戳.PID.UUID` 文件名。文件日志待写队列限制为 `4MB`，超出部分仍输出当前控制台但不再排入文件队列，因此普通代理不等待慢盘。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- 覆盖 analytics 目录不可写时代理成功、内存上限、无未处理异常，以及日志轮转不删除同前缀用户备份；全部使用临时目录和动态端口，不访问真实 `127.0.0.1:4610`。

## 2026-08-13 文件日志也必须批量写入，不能把观测落盘压力转移到日志

### 现象

- analytics 与拦截错误已改为内存 batch，但文件 logger 仍可能每条已记录事件分别调用一次 `WriteStream.write()`。

### 根因与处理

- 文件日志先进入有界内存 batch，默认累计 `64KB` 或最多等待 `500ms` 后合并写入；关闭时主动刷出最后一批。
- 轮转、总保留上限、精确归档名清理和 `4MB` 慢盘队列上限保持不变。队列超限仍输出当前控制台，不阻塞普通代理。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- 测试使用临时目录和动态端口，断言命中日志在最长等待前不立即落盘、到期后合并写入；不访问、停止或重启真实 `127.0.0.1:4610`。

## 2026-08-13 慢盘日志队列上限不能写死

### 现象

- analytics、拦截错误和大部分日志批量参数已经可以从 `config.json` 调整，但慢盘时文件日志待写队列仍固定为 `4MB`，无法按机器内存和磁盘性能调整。

### 根因与处理

- logger 的入队判断和状态返回直接引用固定常量，没有读取 `observability.logs`。
- 新增 `observability.logs.queue_max_bytes`，默认 `4MB`，允许 `64KB..64MB`；logger 使用规范化后的值限制待写队列。`flush_byte_threshold` 同时自动收敛到不超过队列、单文件和总保留上限，避免配置出永远达不到的批次阈值。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- 隔离测试断言自定义队列上限会进入运行配置、批量阈值随有效队列收敛，超过允许范围时回退默认 `4MB`；测试使用临时目录和动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。

## 2026-08-14 观测配置保存必须串行且内存上限要立即生效

### 现象

- 两个同时到达的 `POST /api/config` 都可能从同一旧配置合并局部 patch，后完成的写入会覆盖先完成的观测模式或日志阈值。
- lightweight 模式把内存上限调小后，既有 analytics buffer、拦截错误和日缓存会继续留在内存，直到后续流量触发另一轮裁剪。

### 根因与处理

- 配置构建和异步写盘之间没有单一队列，且配置文件直接覆盖；现在每个保存任务在队列内基于最新 runtime 合并，临时文件写完后原子替换，写入失败返回 `500 config_write_failed` 且保留旧 runtime。
- 保存观测配置后，lightweight 路径立即执行 analytics buffer、拦截错误与日缓存的内存上限收敛，不创建审计快照。

### 防回归与验证

- `node .\test\test-observability-persistence.mjs`
- 该隔离测试以受控配置写入延迟稳定复现并发局部保存，覆盖最终 runtime/磁盘配置合并、目录型配置目标的稳定写失败、以及轻量模式下调上限后立即裁剪；使用临时目录和动态端口，不访问、停止或重启真实 `127.0.0.1:4610`。
