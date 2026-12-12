# 变更记录

本项目遵循 [语义化版本](https://semver.org/lang/zh-CN/)，版本号与 Git tag（`vX.Y.Z`）一一对应。
`0.4.0` 起，版本号在编译期通过 `-ldflags "-X main.version=<tag>"` 注入，可用 `llm-retry-gateway.exe -version` 查看，也会出现在启动日志与 `/__control/status` 响应里。

## [Unreleased]

## [0.5.0] - 2026-12-12

### 新增

- Gemini / Vertex 原生端点 `:generateContent`、`:streamGenerateContent` 接入重试链路：429 无限重试、5xx / 网络错误共用 `max5xxRetries` 预算、请求体缓冲重放，与 `/chat/completions` 等端点一致。
- 流式判定支持 Gemini 的 `?alt=sse`（`alt=SSE` 大小写不敏感）：带 `alt=sse` 用流式响应头超时，否则按非流式处理。
- 回归测试：Gemini 两个端点 429→200、`alt=sse` 超时选择、`isRetryPath` / `wantsStream` 边界。

## [0.4.2] - 2026-12-12

整仓复审后的安全与健壮性修复：日志中的上游 URL 脱敏、退避与超时配置的整数溢出、规则请求头校验、重试路径的方法语义。

### 修复

- 上游 URL 写入日志与 502 错误响应前移除 userinfo 和 query，避免密码 / API Key 泄露。
- 超大 `Retry-After` 秒数先饱和再封顶，不再因 `time.Duration` 乘法溢出而绕过退避封顶。
- 四个秒数时长配置增加 Duration 安全上限，防止溢出成负时长后静默禁用超时。
- 请求规则头值拒绝 NUL、DEL 等控制字符；逐跳头禁止列表与代理清理列表保持一致。
- 重试路径对非 POST 请求返回 405 与 `Allow: POST`，不再静默改写方法。
- 裸主机名校验拒绝 userinfo、query、逗号列表与非法端口；顶层配置字段 `null` 启动即报错。

### 新增

- 上述修复的回归测试，包括 URL 脱敏、Retry-After 溢出、配置溢出、非法头值、405 方法与严格配置校验。

## [0.4.1] - 2026-12-12

审计整仓后的修复与加固：一个退避溢出缺陷、优雅停止的退出码语义、连接池与空闲连接回收，外加文档补齐与回归用例。

### 修复

- **退避时长溢出会让重试变成热循环**：`delaysMs` 单项与 `retryAfterCapRatio` 补上上限（`600000` ms / `1000`），`jitterDuration` 内再夹取一次。此前填一个极大的 `delaysMs` 也能通过校验，`time.Duration` 乘法溢出成负延迟，`sleepWithContext` 把它当 0，429 / 5xx 重试退化成无退避狂打上游。
- **优雅停止不再报 exit 1**：`srv.Shutdown` 的 5 秒收尾窗口到期后取消请求 `BaseContext`，在途的 429 无限重试 / 长流会立即收手并正常退出；此前会被记为 `shutdown error` 并以 1 退出。
- 日志文件加载去掉「刚创建的文件不存在」这条不可达分支（并发删除时按空文件处理）。

### 变更

- 上游连接池：`MaxIdleConnsPerHost` 从默认 2 提到 32，并发 chat 不再反复建连 + TLS 握手。
- `http.Server` 增加 `IdleTimeout`（90s）回收空闲 keep-alive 连接；仍不设 `ReadTimeout`（会误伤大请求体的上传）。
- 文档：补充 WebSocket 不透传、gzip 请求体影响流式判定的已知限制；示例白名单精简为 2 个上游域名。

### 新增

- 回归用例：`delaysMs` / `retryAfterCapRatio` 上限校验与 `jitterDuration` 夹取、模糊配额走 `ambiguousRamp`、`-version` 输出、`idleTimeoutBody.Close` 幂等。

## [0.4.0] - 2026-12-06

以当前 `master` 为基线发布：补齐 `0.3.1` 之后合入的全部能力，并加入可查询的版本号。

### 新增

- **本地控制台（`controlEnabled`，默认关闭）**：`/__control/` 页面显示运行时长、请求数、PID、最近 100 行日志，可一键优雅停止（`srv.Shutdown`，最多等 5 秒）。有副作用的 API 必须带 `X-Control: 1`，跨站请求过不了预检，挡 CSRF。
- **日志落盘并限量**：`logFile` 非空时日志同时写文件，单文件只保留最近 `logMaxLines` 行（默认 100），不会生成 `.1` / `.2`，也不会无限增长。
- **请求改写规则 `requestRules`**：按上游 host / path / method 匹配，命中后覆盖请求体顶层 JSON 字段（`setBody`）与请求头（`setHeaders`）；重试路径与透传路径都生效，改写只做一次，重试不会重复注入。
- **网络层错误重试**：连接重置 / 拒绝、DNS 解析失败、HTTP2 流错误、EOF、响应头超时与 5xx 共用 `max5xxRetries` 预算；重放发生在响应头到达前，对 agent 不可见，预算耗尽回 502。
- **`max5xxRetries: -1`**：5xx 与网络错误无限重试，直到成功或客户端断开。
- **版本号查询**：新增 `-version` 参数，启动日志打印版本，`/__control/status` 返回 `version`，控制台页面标题旁显示版本。

### 变更

- 重试路径从 `/chat/completions` 扩展到 `/responses`、`/messages`；Cloudflare 52x（520–526）与 502/503/504 同路重试，52x 的 HTML 错误页包装为 OpenAI 兼容 JSON。
- 网关判定「重试无意义」的最终响应（配额耗尽 429、5xx 额度用尽）带 `x-should-retry: false`，避免 SDK 再叠加重试。
- Release 工作流用 tag 注入版本号，并以本文件的对应章节作为 Release 说明。

## [0.3.1] - 2026-11-06

### 修复

- 流式透传改用 `ctx.Err()` 判断客户端断开，避免把「上游正常结束」误判为客户端取消。

## [0.3.0] - 2026-11-06

### 新增

- 拦截 5xx 上游返回的 HTML 错误页，包装成 OpenAI 兼容 JSON 后再回给 agent，防止 SDK 解析崩溃。

## [0.2.0] - 2026-11-06

### 新增

- `smallRetryAfterFixed`：`Retry-After` 不超过 ramp 下限时按固定下限退避，跳过爬坡，适配按秒补充令牌桶的上游。
- `responseHeaderTimeoutSec`：响应头超时独立配置，不掐断 SSE 长流。

## [0.1.0] - 2026-11-05

### 新增

- 首个版本：本地单文件 Go 代理网关，剥出路径中的真实上游地址并转发；`/chat/completions` 的 429 无限重试，按分类器选择退避 ramp，`Retry-After` 作为延迟下限。
- 上游 host 白名单、回环监听、Host 头校验（防 DNS rebinding）、API Key 纯透传。
