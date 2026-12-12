# llm-retry-gateway

[![CI](https://github.com/moonqianqiu/llm-retry-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/moonqianqiu/llm-retry-gateway/actions/workflows/ci.yml)
[![Release](https://github.com/moonqianqiu/llm-retry-gateway/actions/workflows/release.yml/badge.svg)](https://github.com/moonqianqiu/llm-retry-gateway/actions/workflows/release.yml)
[![Version](https://img.shields.io/github/v/release/moonqianqiu/llm-retry-gateway?sort=semver&label=release)](https://github.com/moonqianqiu/llm-retry-gateway/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

本地单文件 Go HTTP 代理网关。把 OpenAI 兼容客户端的 base URL 指向网关，网关从请求路径里剥出真实上游地址并转发；对 `/chat/completions`（主）、`/responses`、`/messages`，以及 Gemini / Vertex 原生端点 `:generateContent`、`:streamGenerateContent` 的 HTTP 429 做无限自动重试，并按需处理 5xx / 网络错误；另可按 `requestRules` 改写命中请求的 JSON 请求体顶层字段与请求头；开启 `controlEnabled` 后提供一个只监听回环的 `/__control/` 本地控制台。

```text
Agent 的 base_url = http://127.0.0.1:18888/https://api.openai.com/v1
                     └─ 网关监听 ─┘ └──── 真实上游 ────┘
实际请求路径       = /https://api.openai.com/v1/chat/completions
```

Go 标准库 only，单文件 `main.go`，无第三方依赖，不管理任何 API Key。

## 本地控制台

开启 `controlEnabled` 后，浏览器打开 `http://127.0.0.1:18888/__control/`，可查看运行时长、请求数、监听地址、PID 与最近 100 行日志，并一键优雅停止。

<img src="docs/control-console.png" width="860" alt="本地控制台：运行时长、请求数、监听地址、PID 与最近 100 行重试日志">

更多说明见 [运维与限制](docs/operations.md#本地控制台)。

## 核心特性

- **429 无限重试，5xx 与网络错误共用有限预算**：502/503/504、Cloudflare 52x、Anthropic 529 与网络错误共用 `max5xxRetries`；chat 路径耗尽后 HTML 错误页包装为 OpenAI 兼容 JSON，网络错误回 502。**5xx 重放可能让已执行的非幂等请求重复生成/计费，敏感端点把 `max5xxRetries` 设为 `0`。**
- **首字节前可重试，首字节后不回头**：`WriteHeader` 之后只做流式透传。
- **三路超时**：流式、非流式、透传分别使用 `responseHeaderTimeoutSec`、`nonStreamResponseHeaderTimeoutSec`、`passthroughResponseHeaderTimeoutSec`；响应体还有可选的 `responseBodyIdleTimeoutSec` 空闲超时。
- **请求体默认原样透传，可按规则改写**：仅重试路径缓冲请求体；透传路径只有命中需要改 body 的 `requestRules` 才缓冲。
- **默认安全边界**：只监听回环、默认只放行 `https://` 上游、支持 host 白名单与 Host 头校验（防 DNS rebinding）。
- **可选本地控制台 + 单文件日志**：控制台只走回环，写操作要求 `X-Control: 1`；`gateway.log` 单文件只保留最近 `logMaxLines` 行。安全边界见 [运维与限制](docs/operations.md#本地控制台)。

## 快速开始

```bash
git clone https://github.com/moonqianqiu/llm-retry-gateway.git
cd llm-retry-gateway
go build -o llm-retry-gateway.exe .
./llm-retry-gateway -config config.json
```

查看版本（同时会出现在启动日志与 `/__control/status` 里）：

```bash
./llm-retry-gateway.exe -version
# llm-retry-gateway 0.5.0
```

发版时版本号由 `release.yml` 按 tag 通过 `-ldflags "-X main.version=<tag>"` 注入；本地 `go build` 取 `main.go` 中 `version` 的默认值。版本历史见 [CHANGELOG.md](CHANGELOG.md)。

把 SDK 的 `base_url` / `baseURL` 指向网关，上游地址写在路径里：

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:18888/https://api.openai.com/v1",
    api_key="sk-...",  # 原样透传给上游
)
```

完整步骤——Release 下载、Windows 开机自启、Node SDK 示例与 URL 拼接实测——见 [快速开始](docs/quickstart.md)。

## 文档导航

| 文档 | 内容 |
| :--- | :--- |
| [快速开始](docs/quickstart.md) | 下载 / 构建 / 运行、Windows 自启、Agent 接入与 SDK 实测 |
| [架构与重试](docs/architecture.md) | URL 提取、两阶段处理、429 分类、退避、5xx / 网络错误、3xx、流式透传、请求改写 |
| [配置参考](docs/configuration.md) | 完整 `config.json` 示例、全部字段、`requestRules`、加载顺序与启动校验 |
| [运维与限制](docs/operations.md) | 本地控制台、错误响应、日志、已知限制与排障 |
| [开发与发布](docs/development.md) | 测试、CI / Release、代码结构、非目标 |

## 安全提示

- 默认只监听回环且只允许 HTTPS 上游；共享机器请务必配置 `allowedUpstreamHosts` 白名单。
- `max5xxRetries > 0` 意味着 502/504 等场景可能重放 POST；计费敏感端点设为 `0`。
- 控制台是本机管理面，不是多用户功能；`X-Control: 1` 只挡浏览器跨站 CSRF，不是身份认证。共享机器请保持 `controlEnabled: false`。

## License

MIT — 见 [LICENSE](LICENSE)。
