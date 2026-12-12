# 快速开始

本文覆盖获取代码、构建运行、Windows 开机自启，以及把 OpenAI 兼容客户端接到网关。

## 获取代码或二进制

```bash
git clone https://github.com/moonqianqiu/llm-retry-gateway.git
cd llm-retry-gateway
```

也可以直接从 [Releases](https://github.com/moonqianqiu/llm-retry-gateway/releases) 下载预编译的 `llm-retry-gateway.exe`（附 `SHA256SUMS.txt` 校验），跳过构建步骤。Release 产物由 GitHub Actions 用下面的命令构建：

```bash
go build -trimpath -ldflags "-s -w" -o llm-retry-gateway.exe
```

## 构建与运行

```bash
go build -o llm-retry-gateway.exe .
./llm-retry-gateway -config config.json
```

查看版本：

```bash
./llm-retry-gateway.exe -version
# llm-retry-gateway 0.5.0
```

版本号也会写进启动日志与 `/__control/status`。发版时由 `release.yml` 按 tag 通过 `-ldflags "-X main.version=<tag>"` 注入；本地构建使用 `main.go` 里的默认值。完整版本历史见 [CHANGELOG.md](../CHANGELOG.md)。

Windows 下也可直接运行 `build.bat`（先 `go vet ./...`，再带 `-trimpath -ldflags "-s -w"` 构建）。

`-config` 默认 `config.json`，**相对进程工作目录 CWD**；文件不存在、无法解析、尾随垃圾、顶层不是 JSON 对象（包括 `null`）都会打印错误并退出，**不会静默回退默认值**。

## 开机自启与本地控制台（Windows）

`controlEnabled: true` 时，浏览器打开 `http://127.0.0.1:18888/__control/` 即可管理网关（状态、最近日志、停止按钮）。停止走 `srv.Shutdown`，最多等 5 秒让在途请求收尾；到点仍未结束就取消它们的 ctx（在途重试循环 / 长流立即收手）再退出，退出码 0。

不想看到控制台窗口时，把 `start-hidden.vbs` 的快捷方式放进启动文件夹（`Win+R` → `shell:startup`）：VBS 以隐藏窗口启动 `llm-retry-gateway.exe`；日志由程序写入 `gateway.log`（只保留最近 `logMaxLines` 行，默认 100）。配套脚本：

| 脚本 | 作用 |
| :--- | :--- |
| `start-hidden.vbs` | 隐藏窗口启动（登录自启用） |
| `stop.bat` | `taskkill` 兜底停止（页面打不开时用） |

> 隐藏进程收不到 Ctrl+C，`stop.bat` 是硬杀；日常停止优先用控制台页面的按钮。

控制台的路由、安全边界与日志缓冲，见 [运维与限制](operations.md)。

## 配置 Agent

以官方 SDK 为例，把 `base_url` / `baseURL` 指向网关，上游地址写在路径里：

```python
# openai-python
from openai import OpenAI
client = OpenAI(
    base_url="http://127.0.0.1:18888/https://api.openai.com/v1",
    api_key="sk-...",          # 原样透传给上游
)
```

```javascript
// openai-node
import OpenAI from "openai";
const client = new OpenAI({
  baseURL: "http://127.0.0.1:18888/https://api.openai.com/v1",
  apiKey: "sk-...",
});
```

> **已实测（2026-11-05）**：`openai-python 3.46.0`（自带 vendored `httpx2 2.16.0`，独立 `httpx 0.28.1` 结果一致）与 `openai-node 7.51.0` 均发送 `/https://api.openai.com/v1/chat/completions`——`//` 未合并、`:` 是字面 `0x3A` 而非 `%3A`。原因：两者都走原始字符串 / raw bytes 拼接（`BaseClient._prepare_url` 的 `raw_path` 拼接、`buildURL` 的 `new URL(baseURL + path)`），不使用 `urljoin` 或绝对路径解析。更换 Agent/SDK 后请复验，不要改用 `urllib.parse.urljoin` / `httpx.URL.join()` / `new URL(path, base)` 来拼测试 URL（它们会折叠 `//` 或丢弃前缀）。

### Gemini 原生端点

Gemini / Vertex 的原生 REST 端点也可以走网关，`x-goog-api-key` 头或 `?key=` 都原样转发（白名单要包含上游域名，例如 `generativelanguage.googleapis.com`；示例配置未预置，按需自己加）：

```bash
curl "http://127.0.0.1:18888/https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent" \
  -H "x-goog-api-key: $GEMINI_API_KEY" -H "Content-Type: application/json" \
  -d '{"contents":[{"parts":[{"text":"hi"}]}]}'
```

`:generateContent` 与 `:streamGenerateContent` 都走重试链路。流式请求记得加 `?alt=sse`（Gemini 的流式标志不在 body 里），网关据此选用流式超时。这两个端点按重试路径处理，请求体受 `maxBodyBytes`（默认 16MB）限制——内联大图 / 视频请求如果超过就会 413，需要调大该值。Gemini 的 OpenAI 兼容端点 `/v1beta/openai/chat/completions` 本来就命中 `/chat/completions` 后缀，直接按上面的 SDK 方式接即可。

## 下一步

- 配置字段与规则：[配置参考](configuration.md)
- 重试、分类与超时设计：[架构与重试](architecture.md)
- 控制台、日志、报错与限制：[运维与限制](operations.md)
- 测试、CI/Release 与代码结构：[开发与发布](development.md)
