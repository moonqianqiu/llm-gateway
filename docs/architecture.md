# 架构与重试

本文说明网关的请求路径、429 分类、退避、5xx/网络错误处理，以及阶段二流式透传。配置字段见 [配置参考](configuration.md)。

## 目录

- [URL 提取](#url-提取)
- [两阶段处理](#两阶段处理)
- [429 分类器](#429-分类器)
- [退避](#退避)
- [5xx 与网络错误](#5xx-与网络错误)
- [3xx 重定向](#3xx-重定向)
- [阶段二透传](#阶段二透传)
- [请求改写规则](#请求改写规则)

## URL 提取

网关用裸 `http.Server` + `http.HandlerFunc`（**禁止 `http.ServeMux`**，它的路径清理会合并 `//` 并 301）。优先取 `r.RequestURI` 保留原始路径，HTTP/2 下 `EscapedPath()` 作为防御性回退。

路径必须以 `/https://`（或显式开启后 `/http://`）开头；剥掉首个 `/` 得到上游 URL，再校验 scheme、host 白名单。白名单比较两侧都做归一化（去端口、方括号、尾点、大小写），所以 `api.example.com:443`、`[::1]`、`API.Example.COM.` 都能匹配。写入日志和 502 错误响应的上游 URL 会移除 userinfo 与 query，避免密码或 Query 中的 API Key 泄露。

## 两阶段处理

| 路径 | 阶段一 | 阶段二 |
| :--- | :--- | :--- |
| 以 `/chat/completions`、`/responses`、`/messages`、`:generateContent`、`:streamGenerateContent` 结尾（尾部斜杠忽略，转发路径不变） | 仅接受 POST；请求体读入内存 → 429 / 5xx / 网络错误重试循环 | 流式透传 |
| 其他 | 直接流式转发 `r.Body`（不缓冲、不重试、不包装）；命中 `requestRules` 且需改请求体时先缓冲 | 流式透传 |

重试路径请求体上限 `maxBodyBytes`（默认 16MB），超出返回 413。非 POST 请求命中重试路径时返回 405 与 `Allow: POST`，不会静默改写方法。重试需要把请求体留在内存，**内存放大 ≈ 并发数 × (`maxBodyBytes` + 64KB)**；命中 `requestRules` 的 body 改写还会额外产生 `Unmarshal` + `Marshal` 副本，峰值约为原 body 的 2–3 倍。透传路径显式设置 `req.ContentLength = r.ContentLength`，避免请求体退化成 chunked。

流式判定（`wantsStream`）：OpenAI / Anthropic 看请求体的 `"stream": true`；Gemini / Vertex 看 query 的 `alt=sse`（`alt=SSE` 大小写不敏感）。不带 `alt=sse` 的 `:streamGenerateContent` 会拿到 JSON 数组响应，按非流式处理、使用更长的超时。

**请求改写例外**：透传路径默认零缓冲；只有命中 `requestRules` 且规则要改请求体时才缓冲（上限同样为 `maxBodyBytes`，超限则放弃注入、原样转发并打 Warn）。只注入请求头的规则不缓冲。

## 429 分类器

从 429 响应体提取 `error.type` / `error.code` / `error.message` / 顶层 `message` / `detail` / `code` 拼成 haystack（JSON 解析失败则用整个 body），大小写不敏感子串匹配。**禁止匹配裸数字 `429`**。

严格优先级：

```text
quotaExhaustedPatterns（明确配额耗尽）
  → rateLimitPatterns（明确瞬时限流）
  → ambiguousQuotaPatterns（模糊配额，语义信号；默认 insufficient_quota）
  → Retry-After（时序信号）
  → 未分类
```

语义信号优先于时序信号：所以 `insufficient_quota` + `Retry-After` 判为**模糊配额**（走 `ambiguousRamp`），而不是瞬时限流。明确配额耗尽立即透传上游 429，不重试。`ambiguousQuotaPatterns` 是可配置列表，不再硬编码；空 pattern 会在启动校验时被拒绝（空串的 `strings.Contains` 恒为真，会把所有 429 误判成同一类）。

## 退避

```text
retryAfterCapped = min(parseRetryAfter(Retry-After), 所选 ramp 的 max(delaysMs) × retryAfterCapRatio)
rampDelay        = computeRampDelay(ramp, rampIndex)
delay            = max(retryAfterCapped, rampDelay)      # Retry-After 是下限
rampIndex++                                             # 恒递增

# 实际生效（decideDelay）：
delay = decideDelay(retryAfterCapped, rampDelay, min(delaysMs), jitterRatio, smallRetryAfterFixed)
      ├─ smallRetryAfterFixed && 0 < retryAfterCapped <= min(delaysMs) → min(delaysMs) × 抖动
      └─ 否则                                                          → max(retryAfterCapped, rampDelay)
```

- 正常 ramp 封顶 `10000 × 4 = 40s`；模糊 ramp 封顶 `30000 × 4 = 120s`。
- `delaysMs` 单项上限 `600000`（10 分钟）、`retryAfterCapRatio` 上限 `1000`：两者再大都会在 `time.Duration` 乘法里溢出成负延迟，而负延迟会被 `sleepWithContext` 当成「无需等待」，重试直接退化成热循环。启动校验拒收超限值，`jitterDuration` 内另做运行期夹取兜底。
- 缓坡在**单个 ramp 周期内递增、到顶后按取模回绕循环**（非全局单调）。
- 两种典型行为：
  - 持续 `Retry-After: 60s`（normalRamp）→ `min(60s,40s)=40s`，缓坡恒 ≤10s，`delay` **恒为 40s**，表现为「被 Retry-After 压住」。
  - 持续 `Retry-After: 1` → `delay` 为 `2,2,3,3,3,4.5,4.5,6.75,10,2,...`，锯齿生效。
- 退出条件：客户端断开（静默返回、不写响应）、拿到非 429 响应、明确配额耗尽；网络错误走与 5xx 共用的有限重试（见下；`max5xxRetries: -1` 时无限），耗尽回 502。

**`smallRetryAfterFixed: true` 的额外分支**：当上游 `Retry-After` 解析成功、值 `> 0`、且 **`<=`** 所选 ramp 的 `min(delaysMs)` 时，延迟直接取 `min(delaysMs) × 抖动`，**不与 `rampDelay` 取 `max`**，即跳过爬坡序列。适用于「按秒补充令牌桶」型上游（如持续 `Retry-After: 1` 或 `2`），避免被 ramp 的 2s/3s/4.5s 拖慢。`rampIndex` 仍恒递增，因此 fixed 结束后不会从 ramp 头部重新开始。

## 5xx 与网络错误

**5xx（502/503/504 + Cloudflare 52x + Anthropic 529）** 走 `max5xxRetries` 有限重试（代码默认 `0` 即不重试，shipped `config.json` 为 `5`，`-1` = 无限），延迟复用与 429 相同的 `max(capped, rampDelay)`（含 `Retry-After` 封顶），退避 ramp 用 `normalRamp`，`rampIndex` 与 429 共享递增。

52x 家族（520–526，判定见 `isGatewayFailure`）非 RFC 标准码（Go 标准库无常量），按「哪一环怎么掉链子」区分：

| 状态码 | 含义 |
| :--- | :--- |
| 520 | 源站回了无法解析的响应 |
| 521 | 源站拒连 |
| 522 | 建连超时 |
| 523 | 源站不可达 |
| 524 | 源站响应超时 |
| 525 / 526 | TLS 握手 / 证书失败 |

529 是 Anthropic 的 `overloaded_error`，按链路层过载处理。共同语义：链路层故障、响应未消费任何字节；但 **502/504 可能在源站已经执行完请求、只是响应没回来时发生**，重放 POST 可能重复生成/重复计费——这与网络层错误是同一类风险，不是「重放绝对安全」。对计费敏感的非幂等端点，把 `max5xxRetries` 设为 `0`。

除 524 外均为秒级快速失败，整段并入重试代价可控（持久性故障如 526 多花的重试时间仅 ~20s）。524 的触发时间：标准版文档默认 ~100s，实测部分公益站 20–30s 即回（可能套了 CF 系国内 CDN，或聚合站网关自身超时后合成 524 页），以实测为准。应用层故障（500 等）仍原样透传、不重试。

重试耗尽后，若响应体含 `<html` / `<!doctype html`（大小写不敏感），拦截并包装为 OpenAI 兼容 JSON：

```json
{"error":{"message":"Upstream returned <code> with an HTML error page; intercepted and wrapped by llm-retry-gateway.","type":"upstream_error"}}
```

`Content-Type` 覆写为 `application/json; charset=utf-8`，同时摘掉 `Content-Encoding`（新 body 是明文）；非 HTML 响应体以 `max429BodyBytes`（64KB）截断副本透传——超长错误体极罕见，但截断的 JSON 可能不再是合法 JSON。**该逻辑仅覆盖 chat 路径**；passthrough 路径的 5xx 仍原样透传、不重试。

**网络层错误（连接重置/拒绝、DNS 解析失败、HTTP2 流错误、EOF、响应头超时）**：`client.Do` 返回错误即响应头从未到达，agent 尚未收到任何字节，重放对 agent 不可见。与 5xx 共用同一份 `max5xxRetries` 预算和 `rampIndex` 曲线（`retryNetworkFailure`），没有 `Retry-After` 可参考，退避完全由 `normalRamp` 决定；预算耗尽后回 502（不带 `x-should-retry: false`，SDK 自己的重试是最后的兜底）。唯一代价：上游可能已执行过一次却没能送出响应，重放会让它多生成一次（免费站可接受；OpenAI SDK 对连接错误同样重试）。agent 已断开（ctx 取消）时不重试、不写响应。

## 3xx 重定向

状态码原样返回，但网关会摘掉 `Location` / `Content-Location` 并打 `redirect_suppressed` Warn。否则客户端 SDK 可能自动跟随 `Location` 直达上游，绕过网关的白名单与重试；需要跟随重定向的调用方请自行处理 3xx，不要把网关当透明重定向代理。

chat 与 passthrough 两条路径都执行同样的摘除逻辑。

## 阶段二透传

删除逐跳头后 `copyHeader` + `WriteHeader`，随后用 32KB buffer 循环读写并 `Flusher.Flush()`，保证 SSE 逐块到达。

**逐跳头**（请求侧 + 响应侧都删，且先用 `Values` 展开 `Connection` / `Proxy-Connection` 的 token 再删固定项）：

```text
Connection, Keep-Alive, Proxy-Authenticate, Proxy-Authorization,
Te, Trailer, Transfer-Encoding, Upgrade, Proxy-Connection
```

**端到端头必须原样保留**：`Content-Encoding`、`Content-Type`、`Retry-After`。上游 gzip 压缩的响应要靠 `Content-Encoding` 才能被客户端正确解压。`Content-Length` 在响应侧不删，只在配额耗尽合成响应时按截断后长度 `Set` **覆盖**（覆盖 ≠ 删除）。例外见 [运维与限制](operations.md#已知限制)的「压缩响应体」：chat 路径由网关接管 `Accept-Encoding`，gzip 会被 Go Transport 透明解压。

## 请求改写规则

`requestRules` 在转发前生效，重试路径与透传路径都覆盖：

1. 用上游 `host`（`normalizeHost` 归一）+ `path` + `method` 匹配规则；`match` 里没写的字段不限制。
2. 命中后按数组顺序应用：`setBody` 覆盖 JSON 请求体顶层键，`setHeaders` 用 `Set` 覆盖同名请求头（不会追加出重复行）。
3. 改写只做一次：重试循环复用同一份已改写 body，429 重试 N 次也不会重复注入。
4. 透传路径只有「命中且要改 body」才缓冲（上限 `maxBodyBytes`）；超限或 body 不是 JSON 对象时放弃注入、原样转发并打 Warn。只注入请求头的规则不缓冲。
5. header 注入不会被逐跳头清理吞掉：重试路径先对客户端头做 `delHopByHop`（清掉 `Connection` 里的 token），再注入规则头；透传路径在 `prepareUpstreamHeader` 之后注入。

安全边界：规则只作用于**已通过白名单校验**的上游请求；不能注入 `Host` / `Content-Length` / `Transfer-Encoding` / `Connection` / `Keep-Alive` / `Proxy-Authenticate` / `Proxy-Authorization` / `TE` / `Trailer` / `Upgrade` / `Proxy-Connection` / `Expect` / `Accept-Encoding`（启动校验拒绝）。请求头值含 CR/LF、NUL、DEL 或其他控制字符时也会在启动时被拒绝。规则配置不接触 API Key。

规则字段与匹配语法见 [配置参考](configuration.md#requestrules-字段)。
