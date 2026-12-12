# 运维与限制

本文覆盖本地控制台、日志、错误响应、已知限制与常见排障。构建、启动和 Agent 接入见 [快速开始](quickstart.md)。

## 本地控制台

`controlEnabled: true` 时启用（默认 `false`，关闭时访问返回 404）。页面与接口都在网关同一回环监听上：

<img src="control-console.png" width="860" alt="本地控制台：运行时长、请求数、监听地址、PID 与最近 100 行重试日志">

| 路由 | 方法 | 说明 |
| :--- | :--- | :--- |
| `/__control/` | GET | 内嵌 HTML 页面（浅色）：运行时长 / 请求数 / PID、最近 100 行日志（每 2 秒刷新）、停止按钮 |
| `/__control/status` | GET | JSON：`version` / `pid` / `uptimeSeconds` / `listen` / `configPath` / `logLevel` / `requests` |
| `/__control/logs?tail=N` | GET | JSON：最近 N 行日志（内存环形缓冲，最多 100 行；`tail` 缺省 100） |
| `/__control/shutdown` | POST | 优雅停止：返回 202 后走 `srv.Shutdown`（最多等 5 秒；到点取消在途请求的 ctx 让重试循环/长流立刻收手，再退出，退出码 0） |

**安全边界**：控制接口复用同一回环监听与 Host 校验；所有有副作用的 API 必须带 `X-Control: 1`。浏览器跨站请求带自定义头会先发预检（OPTIONS），网关不回 CORS 头，真实请求发不出去——挡住「恶意网页偷偷停网关」的 CSRF。页面本身不需要该头（地址栏导航带不了自定义头，且无副作用）。页面响应还带 `X-Frame-Options: DENY` 与 `Content-Security-Policy: frame-ancestors 'none'`，防止恶意页面用 iframe 嵌控制台做 clickjacking。不引入 token：`config.json` 是入库文件，不适合放密钥；本机其他用户/进程本来就能 `taskkill`，token 收益有限。若网关进程已死或端口没起来，页面也打不开，用 `stop.bat` / 任务管理器兜底。

**日志缓冲**：`Logger` 在写 stderr / 文件的同时记最近 100 行（`logRingSize`，编译期常量）；`logLevel` 过滤在写入前完成，被过滤的行不会出现在页面上。控制请求本身不计入 `requests`。

## 错误响应

统一 `{"error":"..."}`，`Content-Type: application/json; charset=utf-8`。

| 场景 | 状态码 |
| :--- | :--- |
| 缺少上游 URL 前缀 / 解析失败 / scheme 非法 / 读请求体失败 | 400 |
| 非 POST 请求命中 chat / responses / messages 重试路径 | 405（带 `Allow: POST`） |
| `http://` 上游且 `allowHttp: false` → `http upstream not allowed; set allowHttp: true to enable` | 400 |
| host 不在白名单 | 403 |
| 控制 API 缺少 `X-Control: 1` | 403 |
| 控制接口未启用（`controlEnabled: false`）或未知子路径 | 404 |
| 控制 API 方法不匹配 | 405 |
| 请求 Host 非回环地址（防 DNS rebinding） | 421 |
| 重试路径请求体超过 `maxBodyBytes` | 413 |
| 透传路径上游失败 / 重试路径网络错误重试耗尽 / `http.NewRequest` 失败（后者不重试；均不带 `x-should-retry: false`——网关已用尽自身重试，SDK 自己的重试是最后兜底；会写 `[WARN] upstream request failed`） | 502 |
| 客户端断开（ctx 取消） | 不写响应，静默返回 |
| 明确配额耗尽 | 透传上游 429（前 64KB 截断副本，保留 `Retry-After`），带 `x-should-retry: false` |
| 网关层 5xx 重试耗尽 | HTML 包装为 JSON / 非 HTML 透传，带 `x-should-retry: false` |

## 日志

`[INFO]` / `[WARN]` 级别输出：

- `req`（8 位 hex）、`attempt`、`upstream`（已移除 userinfo 与 query）、`status`；
- `class`、`retry_after`、`retry_used`（分母为配置的预算；`-1` 显示 `unlimited`）、`sleep_ms`；
- `final`：`ok` / `passthrough` / `5xx_retry` / `5xx_intercept` / `5xx_wrapped` / `502`。

`final=502` 表示透传失败、网络错误重试耗尽（或预算为 0 时首次即退），会写 `[WARN] upstream request failed`；流中断用 `logger.Warn` 记日志后结束。3xx 摘掉 `Location` 时输出 `redirect_suppressed`。命中改写规则时输出 `rule`、`body_keys`、`header_keys`；规则命中但 body 超过 `maxBodyBytes` 或不是 JSON 对象时打 `[WARN] rewrite body skipped`。

`srv.ErrorLog` 也接到同一 Logger，handler panic / TLS 握手错误会进 `gateway.log`。同一份日志会进入内存环形缓冲（最近 100 行），供 `/__control/logs` 读取；`logFile` 非空时同时写入文件，只保留最近 `logMaxLines` 行。

## 已知限制

### 重试范围

- 重试路径只认这些后缀：`/chat/completions`、`/responses`、`/messages`、`:generateContent`、`:streamGenerateContent`（尾部斜杠忽略）。Gemini / Vertex 原生端点按路径末尾的方法名匹配，`?alt=sse` 决定选流式还是非流式超时。其余端点（`/embeddings`、`/messages/count_tokens`、`:countTokens`、`:embedContent` 等）走透传：不重试、不包装。重试路径只接受 POST；其他方法返回 405，不会静默改写方法。
- Gemini 的 429（`RESOURCE_EXHAUSTED` / `quota exceeded` / `resource exhausted`）没有专用 pattern，按未分类 429 无限重试；日配额真正耗尽时会一直重试到客户端 / SDK 超时。需要像 OpenAI `insufficient_quota` 那样直接透传，把对应字样加进 `quotaExhaustedPatterns`（注意会同时影响所有上游）。
- 3xx 只保留状态码，`Location` / `Content-Location` 会被摘掉：防止客户端 SDK 自动跟随重定向、绕过网关白名单与重试。需要跟随重定向的调用方请自行处理。
- WebSocket / `Upgrade` 不透传：`Upgrade` 是逐跳头，请求侧和响应侧都会被删除，所以 `ws://` / `wss://` 经网关走不通。需要长连接推送的端点请直连上游。
- 429 配额耗尽透传与 5xx 非 HTML 透传的响应体都固定截断到前 64KB（`max429BodyBytes`），**非字节级透传**：`Content-Length` 按截断后长度重写，截断的 JSON/gzip 副本可能无法被客户端解析。超长错误体极罕见，命中截断时网关会打 Warn 日志。
- 429 响应体截断时是提前 `Close`（未读到 EOF），该连接不会归还共享连接池；错误响应场景可接受。

### 压缩响应体

- 压缩响应体（重试路径）：openai SDK 等客户端默认带 `Accept-Encoding`，Go Transport 此时**不会**自动解压；若原样转发，gzip 压缩的 429 会让分类器拿到压缩字节——`ClassQuotaExhausted` 永不命中，已明确耗尽的配额被无限重试；gzip 压缩的 5xx HTML 错误页同样检测失效，原样漏给 agent。因此重试路径转发前**删除**客户端的 `Accept-Encoding`：Transport 自行只协商 gzip 并透明解压，网关始终读到明文，上述两种情形都被正常处理（有回归用例）。副作用：重试路径回给客户端的响应体总是明文（`br`/`zstd` 不再协商）——回环本机流量，无实际代价。残余盲区：上游无视 `Accept-Encoding` 强行返回非 gzip 压缩体（极罕见），退化为分类不出 / 原样透传。passthrough 路径不检测响应体，`Accept-Encoding` 仍原样转发。
- 压缩请求体（重试路径）：客户端若把请求体压成 gzip（主流 SDK 默认不压），`isStreamRequest` 读不到 `stream` 字段，按非流式处理、改用 `nonStreamResponseHeaderTimeoutSec`；body 与 `Content-Encoding` 仍原样转发，不影响正确性，只影响超时选择。

### 超时与时间预算

- 网络错误也会重试：上游建连后不发响应头会触发响应头超时，视为网络错误，与其他网络错误共用 `max5xxRetries` 预算——预算 > 0 时同一请求最多等 `(max5xxRetries + 1)` 个响应头超时（流式用 `responseHeaderTimeoutSec`，代码与 shipped `config.json` 均为 120s，兜底「标准版 Cloudflare ~100s 才回 524」的最坏情况；该超时只覆盖到响应头，不会掐断 SSE 长流。非流式用 `nonStreamResponseHeaderTimeoutSec`，默认 600s）。**超时类错误的重试会按预算倍数放大等待时间**：务必确认 agent SDK 的整请求 timeout ≥ `(max5xxRetries + 1)` × 单次尝试时间（shipped 配置下流式最坏 ≈ `6 × 120s + 退避`，会顶穿 openai SDK 默认 600s）——不想放大就调小超时或 `max5xxRetries`；真实链路中响应头超时远少于 524，通常由 524 主导等待。挂起连接会占满响应头超时，加剧并发压力。
- 非流式 + 5xx 重试的时间预算更紧：非流式每次成功尝试本身可能就要几分钟，再叠加 `max5xxRetries` 次 524（每次 ~20–30s）可能顶穿 SDK 的整请求超时——SDK 先超时则网关随 ctx 取消停止，表现为 SDK 超时错误而非 524。流式调用不受此影响。
- 5xx 重试耗时：**每次尝试的成本 ≈ 上游自己的超时触发时间**——504 类上游通常 ~60s；524 按标准版 Cloudflare 文档 ~100s，实测部分公益站 20–30s 即回；其余 52x（520/521/522/523/525/526）为秒级快速失败，重试成本可忽略。shipped 默认 `5` 按实测计：最坏 ≈ `6 × 30s + 退避 ≈ 230s`，openai SDK 默认 600s 内从容。设值方法：看网关日志 `attempt=` 的时间戳估出单次尝试成本 × `(max5xxRetries + 1)`，确认不超过 agent SDK 整请求超时（若某条链路单次逼近 100s，`5` 会到 ~610s 顶穿默认超时，调回 `3`）。
- `max5xxRetries: -1` 是无限重试：预算永不耗尽，只在成功或客户端 ctx 取消时停止。退避 ramp 是**循环**的（shipped 约 2–10s 一轮，不会指数增长），持续故障会按这个节奏反复打上游、日志持续增长；实际停止点通常是 agent SDK 的整请求 timeout。除非明确需要，优先用与 SDK timeout 匹配的有限值（如 `5`–`50`）。
- **`max5xxRetries` 没有 20 的硬上限**：填 `50` 就会做 50 次重试（回归用例验证 1 次初始 + 50 次重试 = 51 次尝试）。如果日志只到 ~20 次，通常是客户端 / SDK 的整请求 timeout 先到（例如每轮 ~30s × 20 ≈ 600s），不是配置被静默截断；用日志 `attempt=` 的时间戳估算单次成本，再和 SDK timeout 对齐。
- **5xx 重放可能重复执行非幂等请求**：502/504 可能在源站已经执行完请求、只是响应没回来时发生，重放 POST 可能让图片/文本生成重复计费。这与网络层错误是同一类风险；计费敏感端点把 `max5xxRetries` 设为 `0`。
- **响应体空闲超时**：`responseBodyIdleTimeoutSec` 默认 `0`（不启用），shipped 配置为 `600`；覆盖 stage-2 与 429/5xx 错误体读取，只限制两次 `Read` 之间的空闲，不限制 SSE 总时长。若你的模型会超过 10 分钟不吐任何字节，调大或设为 `0`。
- `x-should-retry: false` 的覆盖面：只在网关**已经判定重试无意义**的最终响应上设置（配额耗尽 429、5xx 额度用尽）。网络错误 502 **不带**此头——网关已用尽自身重试预算，SDK 自己的 `max_retries` 是最后的兜底，代价是最坏再花 `max_retries` 次响应头超时。已核对 openai-python 与 anthropic-sdk-python 的 `_should_retry` 均优先服从此头；Node 版 SDK 及其它客户端未核对，不认此头时退回各 SDK 的默认重试行为（无害，只是慢）。

### 安全与规则

- 空 `allowedUpstreamHosts` 默认允许任意上游：回环监听下本机网页可借网关盲打内网。共享机器请务必配置白名单。
- 请求改写只做**顶层键覆盖**，不支持嵌套路径（`a.b.c`）或数组下标；命中后请求体会按 `json.Marshal` 重排键序并压缩空白——JSON 语义不变，但仅影响命中规则的请求。
- 透传路径命中且需改 body 时，缓冲上限为 `maxBodyBytes`：超限或 body 不是 JSON 对象时**放弃注入、原样转发并打 Warn**。规则不会让请求失败，但此时注入不生效，需看日志确认。
- 规则按解码后的上游路径 `u.Path` 匹配。重试路径只接受 POST，`match.method` 可精确匹配 `POST`；其他方法会在转发前返回 405。

### 控制台与日志

- 控制台是本机管理面，不是多用户功能：`controlEnabled: true` 后，本机任何用户/进程都能调用控制接口（回环监听不区分用户）；`X-Control: 1` 只挡浏览器跨站 CSRF，不是身份认证。单人本机场景可接受，共享机器请保持关闭。
- 控制台日志只保留内存中最近 100 行，重启即清空；完整历史看 `gateway.log`（程序按 `logMaxLines` 只保留最近 100 行，单文件，通常几十 KB）。
- 日志文件是整体重写：新行导致超过上限时会重写整个文件（日志量低，代价可忽略）；用编辑器打开该文件时可能阻止重写，关掉编辑器即可恢复。**同一 `logFile` 不要给多个实例共用**：每个实例用独立日志文件；同一 `listen` 端口重复启动会在 bind 阶段 exit 1，不会碰日志。
- 网关进程死亡或端口未监听时，控制台页面打不开，需 `stop.bat` / 任务管理器兜底。
