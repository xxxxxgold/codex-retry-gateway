# 测试目录规范

所有新增测试文件统一放在本目录，不再向 `scripts/` 新增测试文件。

历史测试主体已统一归位到本目录。`scripts/test-*.mjs` 与对应 PowerShell 包装脚本继续保留为兼容入口，只负责转发到本目录中的同名测试。

新增测试应遵循以下规则：

- Node.js 测试使用 `.mjs`，直接通过 `node .\test\<name>.mjs` 执行，不额外引入测试框架或包管理器。
- 使用独立临时目录和动态空闲端口，不能读写真实用户配置或接管 `127.0.0.1:4610`。
- 在 `finally` 中停止子进程和临时服务、关闭端口并清理临时文件。
- 涉及 gateway 安装、启动、停止或恢复的生命周期测试必须串行执行。
- 行为改动先补可复现的失败测试，再做最小实现；验证命令同步维护到 `build.md`。

兼容生命周期入口 `scripts/test-install-restore.mjs`、`scripts/test-launch-ui.mjs` 与 `scripts/test-launch-ui-unix.mjs` 共同覆盖同一 provider 下两个账号的 live rehydrate。夹具在一次配置 POST 中提交两个账号的 credential ops，并断言 `config_revision` 只增加一次、两个 raw Bearer key 按 provider/account ID 精确保留、public status 对每个账号只暴露 `credential_configured` 与脱敏预览且不包含任一 raw secret。三套进程测试必须继续按 `build.md` 串行运行。

`test-request-links.mjs` 的可见浏览器夹具使用 `REQUEST_LINKS_TEST_HOLD=1`，输出 `READY` 后由假上游动态端口上的隔离 stop URL 释放；控制请求不经过被测 gateway，也不会污染请求链接序号。与 `REQUEST_LINKS_TEST_STOP_BEFORE_READY=1` 同时启用时，测试会自动在 HOLD 回调安装前调用 stop，用于回归 pending stop 闩锁；两种模式都必须等到最终断言完成后才输出 `PASS`。

`test-request-error-persistence.mjs` 使用独立 `mkdtemp()` 状态目录、假上游和动态空闲端口，并会用同一临时状态目录串行启动两次 gateway 验证跨重启读取。它直接构造启动/写入/GET 保留裁剪、未来 5 分钟容差、合法但超过 16 MiB 的快照、4001 条原始 records、损坏 schema 与 I/O 故障夹具，并验证 gateway 实际接管的上游 JSON/SSE 错误预览最多保留 `64 KiB`、可记录总字节数/截断/未脱敏状态；还通过测试专用写入延迟验证 Node/PowerShell 普通 stop 会在终止前等待最后 generation。测试必须独立串行运行，并由 `finally` 回收所有 gateway 子进程、假上游、端口和临时文件；不得改为共享真实状态目录或固定到 `4610`。

`test-observability-persistence.mjs` 使用独立 `mkdtemp()` 状态目录、假上游和动态空闲端口，覆盖默认 lightweight 模式仅内存保存 analytics/拦截错误、audit 模式达到数量/字节/时间批量阈值后落盘、analytics 目录不可写时的有界内存与代理可用性、文件日志在字节/时间阈值前先留在内存并在到期后合并写入、日志轮转与总容量上限且不删除同前缀用户备份、`state.json` 的约 3 秒 single-flight 缓存，以及低于阈值时通过恢复关闭仍刷出最后一批观测数据。半上传恢复用 request-links 的 `preparing` 状态确认请求已经进入 gateway 的 in-flight 生命周期后才触发 restore，避免依赖固定等待时间。测试由 `finally` 回收 gateway、假上游、端口和临时文件，且动态端口明确拒绝 `4610`。

`test-request-concurrency-queue.mjs` 使用临时 config/state、假上游和动态非 `4610` 端口，覆盖缺失字段的 `true/15` 运行时默认、全局 FIFO 外层执行槽位、运行中 `2 -> 4 -> 1` 的调高/调低语义、关闭上限后的即时 FIFO 排空和直通新请求、严格 `1..64` 配置校验，以及默认 100 个 admission waiter 被接纳、第 101 个立即返回 `503 gateway_queue_full` 的合同。已接纳 waiter 没有 gateway queue timeout；溢出请求不读取完整正文、不创建 attempt、不调用上游。它还覆盖 `queue_offset` 分页、endpoints 外普通 bypass 路径仍受槽位、队列饱和时 health/status/config 管理面可用、HTTP 503 重试等待持续占用外层槽位，以及排队客户端断开后后继 waiter 前移。隔离 restore 触发 graceful shutdown 时，先断开的 waiter 保持 `client_disconnected`，其余 queued waiter 收到稳定 `503/codex_retry_gateway_error/gateway_shutting_down`。测试在 `finally` 中停止 gateway、关闭假上游并删除临时目录。

Provider-pool 纯运行时测试不启动 gateway：

- `test-provider-pool-scheduler.mjs` 覆盖 priority overflow、同 tier provider normalized least-load/稳定轮转、fixed-point recovery weighted share、失败 reservation 零 credit、账号 least-load、weighted affinity discovery、ready-ticket 绕过和复合 lease 原子性。
- `test-provider-pool-hot-reload-runtime.mjs` 覆盖 cap 继承、disable/delete identity 与 draining。
- `test-provider-pool-health.mjs` 覆盖 cooldown、breaker、half-open、epoch 和渐进恢复。
- `test-provider-pool-affinity-runtime.mjs` 覆盖进程内 binding、TTL/LRU、in-use lease、CAS replace/bind、超容量多 ID 原子拒绝和 secret-free aggregate snapshot。

Provider-pool gateway/UI 测试全部使用临时 raw config/state、假上游、动态非 `4610` 端口和 `finally` 清理，并按 `build.md` 串行运行：

- `test-provider-pool-config-security.mjs` 覆盖 schema/revision、完整 public snapshot、`keep|replace|clear`、账号缺省 `state_scope_id === account.id`、secret projection、Origin/loopback guard、写盘失败和 admission cap 校验。
- `test-provider-pool-model-routing.mjs` 覆盖 credential/Cookie/Set-Cookie 隔离、immutable requested model、exact route，以及 HTTP 401、可归类的结构化 auth/model/capacity、HTTP 200 SSE failure、写前断流的 provider switch 和写后零重放；任意 `response.failed` 不会自动快切，switch 不消耗旧 policy/guard budget。redactor 回归还覆盖会与默认 marker 碰撞的短 ASCII key、该 key 的全部字节切分位置、逐字节与重复 key、clean/error EOF 严格前缀、marker 边界重新合成、自重叠 key、陈旧 digest/validator/range header、204/null body，以及 Pool `206 Partial Content` 的稳定 fail-closed。
- `test-provider-pool-health-gateway.mjs` 与 `test-provider-pool-hot-reload-gateway.mjs` 覆盖 scoped health、人工解除、revision、credential snapshot 和在途 draining。
- `test-provider-pool-leases-lifecycle.mjs` 覆盖 dispatch waiting、physical lease、hot disable 与 graceful shutdown，并通过延迟 `reader.cancel()` 证明 bounded cleanup 点前后继 fetch 不能越过 cap。
- `test-responses-provider-affinity.mjs` 覆盖 Responses hit/miss/stale discovery、ID 原样保留、SSE commit 边界和 continuation 丢弃轮隔离。
- `test-provider-pool-management-ui.mjs` 使用 Chromium 覆盖 provider/account/route 编辑、新 provider 首账号与新增账号默认独立 state scope、write-only 密钥、CAS 冲突草稿保留、精确 health release、桌面与 `375px` 几何、主题按钮与 Affinity 行零交叠，以及 console/page/request/non-2xx 归因。真实可见浏览器验收仍需单列，不能由 headless 结果替代。

需要可见浏览器验收时，使用 `$env:PROVIDER_POOL_UI_TEST_HOLD='1'; node .\test\test-provider-pool-management-ui.mjs` 启动同一隔离夹具。测试只会输出动态非 `4610` 的 `READY <ui-url> stop=<fixture-stop-url>`；验收结束后向 stop URL 发送 `POST`，夹具才会统一回收 gateway、假上游和临时目录。
