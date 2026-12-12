# 开发与发布

本文覆盖测试、CI/Release、代码结构与非目标。运行方式见 [快速开始](quickstart.md)。

## 测试

```bash
go test ./... -v
```

`main_test.go` 覆盖：

- URL 提取与白名单归一化、四类分类器优先级、退避与 `Retry-After` 解析（含封顶与溢出防护）；
- 逐跳头展开、合成响应 `Content-Length` 覆盖、错误响应格式、配置校验与环境变量覆盖、未知键拒绝；
- 请求改写规则：启动校验、host/path/method 匹配、顶层覆盖与 `json.RawMessage` 保精度、header 覆盖不追加、重试 / 透传两条路径、未命中逐字节不变、超限 / 非 JSON 原样转发、多规则后写覆盖；
- 端到端：429 重试→200、配额耗尽透传与 >64KB 截断、网络错误重试→成功 / 预算耗尽 502 / 与 5xx 共用同一预算 / 预算为 0 时不重试 / 预算为 `-1` 时无限重试（5xx 与网络错误各一组，越过有限预算继续直到成功） / agent 断开不重试；
- 非 chat 透传不重试且 `Content-Length` 不退化、`/responses`、`/messages` 与带尾部斜杠的 chat 路径同样走重试循环、Gemini `:generateContent` / `:streamGenerateContent` 同样走重试循环、流式 / 非流式各自的响应头超时、Gemini `alt=sse` 选流式 client；
- `x-should-retry: false` 只出现在网关判定重试无意义的最终响应上、`Expect` 头不透传、gzip 压缩的配额耗尽 429 不无限重试、gzip 压缩的 5xx HTML 照常包装为 JSON、524 及 52x 家族（520–526）与 502/503/504 同路（重试→成功 + HTML 包装）、400/403/413/421、`//` 前缀保留回归；
- 本地控制台：未启用 404、缺 `X-Control` 403、页面 / 状态 / 日志尾部、优雅停止幂等、方法不允许、未知子路径、环形缓冲上限与 `tail` 解析。

新增回归：

- 严格配置（尾随垃圾 / 第二个对象 / `null` / 数组 / 顶层字段 `null`）、空 pattern 拒绝与防御性跳过、`readLimited` 读错误不超上限；
- URL 日志与 502 错误响应脱敏（移除 userinfo / query）、超大 `Retry-After` 饱和后正常封顶、四个时长配置的 Duration 溢出防护；
- 裸主机名严格校验（拒绝 userinfo / query / 非法端口）、规则请求头控制字符与完整逐跳头列表拒绝、重试路径非 POST 返回 405；
- Anthropic 529 重试并包装、3xx `Location` 摘除（chat 与 passthrough 两条路径）；
- 透传路径独立响应头超时、`max5xxRetries=50` 实际 51 次尝试（不存在 20 硬上限）；
- 响应体空闲超时（stage-2 与 429/5xx 错误体）、规则头不被客户端 `Connection` token 删除；
- 控制台 `X-Frame-Options` / CSP、`streamResponse` 的读错误 / 客户端断开 / 写失败日志、`srv.ErrorLog` 经 `loggerWriter` 进入同一 Logger；
- main 启动 bind 失败 exit 1 且不创建 `gateway.log`、`-version` 输出；
- 退避时长溢出防护（`delaysMs` / `retryAfterCapRatio` 启动校验上限 + `jitterDuration` 运行期夹取）、模糊配额命中后走 `ambiguousRamp`、`idleTimeoutBody.Close` 幂等。

> 本地 mock 用 `httptest.NewServer` 时需 `allowHttp: true`；`httptest.NewTLSServer` 可配合默认 `allowHttp: false`。
> `-race` 需要 cgo + gcc，本机无 gcc 时跳过。

## CI 与 Release

| 工作流 | 触发 | 做什么 |
| :--- | :--- | :--- |
| `ci.yml` | push / PR 到 `master` | `gofmt` 检查 + `go vet ./...` + `go test ./... -count=1`，`ubuntu-latest` 与 `windows-latest` 双平台 |
| `release.yml` | 推送 `v*` tag；也可手动 `workflow_dispatch`（需填已存在的 tag 名） | 在 `windows-latest` 上 vet/test → 按 tag 注入版本号构建 exe → 生成 `SHA256SUMS.txt` → 取 `CHANGELOG.md` 中对应版本章节作为 Release 说明（没有则退回 `--generate-notes`），建 Release 并上传两个产物 |

发一个版本：

```bash
git tag -a v0.5.0 -m "v0.5.0"
git push origin v0.5.0
```

发版前先在 `CHANGELOG.md` 里写好该版本章节（`## [0.5.0] - YYYY-MM-DD`），Release 说明会直接取这一段；`main.go` 中的 `version` 默认值也同步改成同一个号。`-version` 与 `/__control/status` 会返回运行中实例的版本。

`release.yml` 显式声明了 `permissions: contents: write`——仓库默认的 workflow 权限是只读，不声明会导致创建 Release 失败。

## 代码结构（`main.go`）

```text
1.  imports（crand "crypto/rand" + mrand "math/rand" 别名；min/max 内建、slices.Min/Max 取 ramp 极值，均 Go 1.21+）
2.  版本变量 / 常量：version、hopByHopHeaders、max429BodyBytes、logRingSize、retryPathSuffixes + isRetryPath、错误消息、gatewayError
3.  类型：Config, RampConfig, RequestRule, RuleMatch, Control, Classification, Logger（环形缓冲 + 单文件行数上限）, lineFile / newLogger, LogLevel, levelFromString, upstreamClients
4.  newUpstreamClients(streamHeaderTimeout, nonStreamHeaderTimeout) → newHTTPClient(respHeaderTimeout)（第三个 passthrough client 由 main 按配置覆盖；ResponseHeaderTimeout 由配置传入、CheckRedirect）；client 在 main() 构造后经参数传递，无包级变量
5.  main（-version；先 net.Listen 再建 logger，bind 失败 exit 1；启动日志带版本；`BaseContext` 承载请求 ctx、`IdleTimeout` 回收空闲连接；shutdown 先给 5s 收尾窗口，到点取消 `baseCtx` 让在途重试/长流收手，退出码 0；srv.ErrorLog 接 Logger）/ loadConfig / validateConfig / validateRequestRules / validRuleName / validHeaderName / newControl / errCh + ctl.done + select 优雅关闭
6.  handle / isControlPath / extractUpstreamURL / normalizeHost / isLoopbackHost / isStreamRequest / matchRules / rulesNeedBody / rewriteBody / applyRuleHeaders / ruleNames / writeUpstreamFailure / handleChat / handlePassthrough
7.  forwardWithRetry / isGatewayFailure / suppressRedirect / readBodySnippet / retryGatewayFailure / retryNetworkFailure / wrapGatewayFailure / buildSyntheticResponse
8.  classify / matchesAny / extractTextForMatching / readLimited
9.  decideDelay / computeRampDelay / parseRetryAfter / capRetryAfter / sleepWithContext / rampFor
10. streamResponse / newIdleTimeoutBody / copyHeader / prepareUpstreamHeader / delHopByHop / writeJSONError
11. newRequestID
12. Control / serve / requireControl / parseTail / controlPageHTML（status 含 version）
```

## 不做什么

Key 池 / 轮换 / 降级、主动限流、配置热重载、完整管理 Web UI（仅本机 `/__control/` 状态页）、完整 SSE 缓冲、响应体修改、嵌套 JSON 路径（`a.b.c`）改写、按模型字段匹配、API Key 管理（无环境变量注入、无兜底）、非 chat 端点重试、WebSocket / `Upgrade` 透传、`maxRetries`。
