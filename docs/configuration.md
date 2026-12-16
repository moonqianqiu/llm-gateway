# 配置参考

`config.json` 是纯 JSON，**不支持注释**。本文列出完整字段、`requestRules` 规则、加载顺序与启动校验；重试行为见 [架构与重试](architecture.md)。

## 完整示例

```json
{
  "listen": "127.0.0.1:18888",
  "allowHttp": false,
  "allowedUpstreamHosts": [
    "developer.amd.com.cn",
    "token.sensenova.cn",
    "ai.gitee.com"
  ],
  "maxBodyBytes": 16777216,
  "logLevel": "info",
  "controlEnabled": true,
  "logFile": "gateway.log",
  "logMaxLines": 100,
  "normalRamp": {
    "delaysMs": [2000, 2000, 3000, 3000, 3000, 4500, 4500, 6750, 10000],
    "jitterRatio": 0.25
  },
  "ambiguousRamp": {
    "delaysMs": [4000, 6000, 9000, 13500, 20250, 30000],
    "jitterRatio": 0.25
  },
  "retryAfterCapRatio": 4,
  "responseHeaderTimeoutSec": 120,
  "nonStreamResponseHeaderTimeoutSec": 600,
  "passthroughResponseHeaderTimeoutSec": 600,
  "responseBodyIdleTimeoutSec": 600,
  "smallRetryAfterFixed": false,
  "max5xxRetries": 5,
  "quotaExhaustedPatterns": [
    "credit_balance_exhausted",
    "organization_usage_limit_exceeded",
    "organization_spend_limit_exceeded",
    "project_spend_limit_exceeded",
    "daily usage limit exceeded"
  ],
  "rateLimitPatterns": [
    "rate_limit_exceeded",
    "token_rate_limit_exceeded",
    "ip_rate_limit_exceeded",
    "concurrency_rate_limit_exceeded",
    "tpm exhausted",
    "rpm exhausted"
  ],
  "ambiguousQuotaPatterns": [
    "insufficient_quota"
  ],
  "requestRules": [
    {
      "name": "sensenova-image-no-watermark",
      "match": {
        "upstreamHost": "token.sensenova.cn",
        "path": "/v1/images/generations",
        "method": "POST"
      },
      "setBody": {
        "watermark": false,
        "self_correction": true
      }
    },
    {
      "name": "qwen-embedding-dimensions-4096",
      "match": {
        "upstreamHost": "ai.gitee.com",
        "path": "/v1/embeddings",
        "method": "POST"
      },
      "setBody": {
        "dimensions": 4096
      }
    }
  ]
}
```

## 配置字段

| 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `listen` | string | `127.0.0.1:18888` | 只允许 `127.0.0.1` / `::1` / `localhost` |
| `allowHttp` | bool | `false` | 是否允许 `http://` 上游；默认关闭以防 Key 明文出网 |
| `allowedUpstreamHosts` | []string | `[]`（shipped `config.json` 已填 3 个上游域名） | 上游 host 白名单（只填域名，可带端口；比较时会归一化端口/方括号/尾点/大小写，不要带协议或路径）。为空允许所有但启动打风险提示；**填上后，本机恶意网页借网关盲打内网（localhost CSRF）会被 403 挡住**——单人本机场景最便宜的安全修复 |
| `maxBodyBytes` | int | `16777216` | 重试路径请求体上限（16MB）。`/messages` 等端点带长上下文 / 图片时请求常超几百 KB，默认值留足余量；透传路径默认不受此限制，但命中需要改 body 的 `requestRules` 时，缓冲同样受此上限约束 |
| `logLevel` | string | `info` | `debug` / `info` / `warn` / `error` |
| `controlEnabled` | bool | `false`（shipped `config.json` 为 `true`） | 启用 `/__control/` 本地控制台（状态 / 日志尾部 / 优雅停止）；见 [运维与限制](operations.md#本地控制台) |
| `logFile` | string | `""`（shipped `config.json` 为 `gateway.log`） | 非空时日志同时写入该文件（相对 CWD）；空 = 只写 stderr |
| `logMaxLines` | int | `100` | 日志文件保留的最大行数（单文件，超出丢弃最旧行）；`logFile` 非空时须在 `[1,10000]` |
| `normalRamp.delaysMs` | []int | 见示例 | 瞬时限流 / 未分类退避序列，循环使用；取值 `[1,600000]`（毫秒），超上限会让 `time.Duration` 乘法溢出成负延迟、退避退化成热循环，故启动即拒 |
| `normalRamp.jitterRatio` | float | `0.25` | 抖动比例，范围 `[0,1]` |
| `ambiguousRamp.delaysMs` | []int | 见示例 | 模糊配额退避序列，循环使用；上限同 `normalRamp` |
| `ambiguousRamp.jitterRatio` | float | `0.25` | 同上 |
| `retryAfterCapRatio` | int | `4` | `Retry-After` 封顶比例，封顶 = 所选 ramp 的 `max(delaysMs) × 该值`；取值 `[1,1000]`，防止乘法溢出后封顶失效 |
| `responseHeaderTimeoutSec` | int | `120` | 等上游响应头的超时秒数；覆盖建连后到响应头之间，不掐断 SSE 长流。超时视为网络错误，按 `max5xxRetries` 重试，耗尽 → 502。**须大于上游自身的 524/504 触发时间**：标准版 Cloudflare 文档默认 ~100s，实测部分公益站 20–30s 就回——不确定链路时取 120 兜底两者；该超时只卡响应头，正常流式请求头到得快、不受影响。上游若在 ~60s 内必然回 504（如 Azure Application Gateway），可调小到 65 免得对死连接傻等。不得超过 Duration 安全上限 `9223372036` 秒 |
| `nonStreamResponseHeaderTimeoutSec` | int | `600` | 仅用于请求体 `"stream": true` 之外的请求（重试路径）：非流式的响应头要等整段回答生成完才出，用短的 `responseHeaderTimeoutSec` 会把思考超过 2 分钟的长回答掐成 502。默认 600 与 openai SDK 默认整请求超时对齐；`0` = 不设上限，只受客户端超时约束（客户端断开即取消）。透传路径不复用它，见下一行。不得超过 Duration 安全上限 `9223372036` 秒 |
| `passthroughResponseHeaderTimeoutSec` | int | `0`（回退到 `responseHeaderTimeoutSec`；shipped `config.json` 为 `600`） | 透传路径（chat / responses / messages 之外的端点）的响应头超时。图片生成等慢接口常超过 120s，shipped 配置单独放到 600；`0` = 复用 `responseHeaderTimeoutSec`。不得超过 Duration 安全上限 `9223372036` 秒 |
| `responseBodyIdleTimeoutSec` | int | `0`（默认不启用；shipped `config.json` 为 `600`） | 响应体读取的空闲超时：两次 `Read` 之间超过该秒数没有数据就关闭 body，避免上游发完头后挂起、handler 永久占用连接。`0` = 禁用（长时间无输出的 SSE 长流安全）。覆盖 stage-2 与 429/5xx 错误体读取，不限制总时长。不得超过 Duration 安全上限 `9223372036` 秒 |
| `smallRetryAfterFixed` | bool | `false` | `true` 时：若 `Retry-After > 0` 且 **`<=`** 所选 ramp 的 `min(delaysMs)`，延迟固定为 `min(delaysMs) × [1-jitterRatio, 1+jitterRatio]`，跳过 ramp 爬坡；其余情况仍走 `max(capped, rampDelay)`。`false` 为原行为 |
| `max5xxRetries` | int | `0`（shipped `config.json` 为 `5`） | 5xx（502/503/504 + Cloudflare 52x 520–526 + Anthropic 529）与网络层错误共用的最大重试次数（走 normalRamp 退避，与 429 共享 `rampIndex`；5xx 尊重 `Retry-After`）。`0` = 不重试，`-1` = 无限重试（直到成功或客户端断开），`N > 0` = 最多 N 次。**没有 20 的硬上限**（填 50 就重试 50 次）；如果只看到 ~20 次，先看客户端/SDK 的整请求 timeout 是否先到（见 [运维与限制](operations.md#已知限制)的时间预算）。5xx 重试耗尽后：响应体为 HTML 则拦截并包装为 OpenAI 兼容 JSON 错误，否则原样透传；网络错误耗尽回 502 |
| `quotaExhaustedPatterns` | []string | 见示例 | 明确配额耗尽子串（大小写不敏感） |
| `rateLimitPatterns` | []string | 见示例 | 明确瞬时限流子串（大小写不敏感） |
| `ambiguousQuotaPatterns` | []string | `["insufficient_quota"]` | 模糊配额子串（大小写不敏感）：命中后走 `ambiguousRamp` 并重试，不直接判定配额耗尽。可删空以关闭该语义信号 |
| `requestRules` | []RequestRule | `[]`（shipped `config.json` 含 SenseNova 图片规则与 Qwen Embedding `dimensions` 规则） | 请求改写规则数组，字段见下表；未命中的请求完全不受影响 |

## requestRules 字段

| 规则字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `name` | string | 必填且唯一，仅允许字母、数字与 `.` `_` `-`；会出现在日志里 |
| `match.upstreamHost` | string | 上游裸域名（不带 scheme/路径）；比较前经 `normalizeHost` 归一（大小写、端口、尾点） |
| `match.path` | string | 上游路径，大小写敏感，必须以 `/` 开头 |
| `match.pathMatch` | string | `exact`（默认）/ `prefix` / `suffix` |
| `match.method` | string | HTTP 方法，大小写不敏感；不写则不限制 |
| `setBody` | object | 覆盖进请求体**顶层**的 JSON 键值；值可以是任意 JSON（布尔 / 字符串 / 数字 / 对象） |
| `setHeaders` | object | 用 `Set` 覆盖写入上游请求头；禁止 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Keep-Alive`、`Proxy-Authenticate`、`Proxy-Authorization`、`TE`、`Trailer`、`Upgrade`、`Proxy-Connection`、`Expect`、`Accept-Encoding`；值不得含控制字符（HTAB 除外） |

`match` 至少写 `upstreamHost` 或 `path`（防止空 match 命中全部请求）。多条规则同时命中时按数组顺序应用，**后写覆盖先写**（body 键与 header 同理）。`setBody` 只做顶层键覆盖，不支持嵌套路径或数组下标。

行为与匹配顺序见 [架构与重试 · 请求改写规则](architecture.md#请求改写规则)。

## 加载顺序与校验

**加载顺序**：默认值 → `config.json` → 环境变量 `LISTEN` / `LOG_LEVEL`。未知键名（拼写错误）启动即报错，不静默忽略；配置文件必须是**单个 JSON 对象**（`null`、数组、尾随垃圾、第二个对象都启动报错）；顶层字段值为 `null` 也会启动报错，但 `setBody` 内的任意 JSON 值（包括 `null`）仍合法；`allowedUpstreamHosts` 条目必须是裸主机名（含 scheme、路径、userinfo、query 或非法端口会启动报错）；`logLevel`（含 `LOG_LEVEL` 环境变量）只接受 `debug` / `info` / `warn` / `error`，拼错同样启动报错。

**启动校验**（任一失败即退出）：配置文件存在且是单个 JSON 对象，且顶层字段不为 `null`；`listen` 为回环地址；`maxBodyBytes >= 1024`；`retryAfterCapRatio ∈ [1,1000]`；`responseHeaderTimeoutSec >= 1`；`nonStreamResponseHeaderTimeoutSec >= 0`；`passthroughResponseHeaderTimeoutSec >= 0`；`responseBodyIdleTimeoutSec >= 0`；四个时长字段均不得超过 Duration 安全上限 `9223372036` 秒；`max5xxRetries >= -1`（`-1` = 无限）；`logFile` 非空时 `logMaxLines ∈ [1,10000]`；两个 ramp 的 `delaysMs` 非空且全部 `∈ [1,600000]`、`jitterRatio ∈ [0,1]`；`quotaExhaustedPatterns` / `rateLimitPatterns` / `ambiguousQuotaPatterns` 的每个 pattern `TrimSpace` 后非空；`requestRules` 的 name 非空且唯一、match 至少含 host/path、host 为合法裸主机名、path 以 `/` 开头、`pathMatch` 合法、`setBody` 值均为合法 JSON、`setHeaders` 不注入传输层头且名字/值合法（无控制字符，HTAB 除外）。

`max429BodyBytes` 是编译期常量 `64 * 1024`，**不是配置项**：429 响应体读取上限与请求体上限解耦，分类只需 body 前缀做子串匹配。
