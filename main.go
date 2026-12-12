// llm-retry-gateway — 本地 LLM 429 重试代理网关（单文件、Go 标准库 only）。
//
// Agent 把 OpenAI 兼容 base URL 指向 http://127.0.0.1:18888/https://upstream.host/v1，
// 网关剥离前缀后转发到真实上游；/chat/completions、/responses、/messages，以及
// Gemini / Vertex 的 :generateContent、:streamGenerateContent 的 429 无限重试，
// 网关层 5xx（502/503/504 + Cloudflare 52x + Anthropic 529）与网络层错误共用 max5xxRetries 重试（-1 = 无限）。
// 另可按 requestRules 改写命中请求的 JSON 请求体顶层字段与请求头。
package main

// ---------------------------------------------------------------------------
// 1. imports（固定标准库集合；不引入 errors 包，网关错误用 gatewayError 承载状态码）
// ---------------------------------------------------------------------------

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	mrand "math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
)

// ---------------------------------------------------------------------------
// 2. 常量
// ---------------------------------------------------------------------------

// version 是网关版本号。Release 工作流用 -ldflags "-X main.version=<tag>" 注入；
// 源码里的默认值供本地 go build / go run 使用，发版时与 tag 保持一致。
var version = "0.4.2"

const max429BodyBytes = 64 << 10 // 65536，429 分类 / 5xx HTML 检测共用的响应体读取上限，与 maxBodyBytes 解耦

// logRingSize 是 /__control/logs 能看到的最大日志行数；内存占用上限约 100 行 × 单行长度。
const logRingSize = 100

// maxRampDelayMs 是 ramp.delaysMs 单项上限（10 分钟，远超任何合理退避）。
// 超过它 time.Duration(v) * time.Millisecond 会整型溢出成负值，而负延迟会被
// sleepWithContext 当作「无需等待」，429 / 5xx 重试就退化成无退避的热循环。
const maxRampDelayMs = 600_000

// maxRetryAfterCapRatio 是 retryAfterCapRatio 上限。封顶 = max(delaysMs) × 该值，
// 再大同样会在 Duration 乘法里溢出（溢出后 capRetryAfter 只能放弃封顶）。
const maxRetryAfterCapRatio = 1000

// maxTimeoutSeconds 是秒数配置转换为 time.Duration 前的安全上限，避免乘法溢出成负时长。
const maxTimeoutSeconds = int64((1<<63 - 1) / int64(time.Second))

// shutdownGrace 是优雅停止时给在途请求的收尾窗口；到点仍未结束就取消它们。
const shutdownGrace = 5 * time.Second

// retryPathSuffixes 列出走「缓冲请求体 → 429/5xx 重试 → HTML 包装」的端点：
// OpenAI /chat/completions、/responses，Anthropic /messages，
// Google Gemini / Vertex 的 :generateContent、:streamGenerateContent。
// 其余路径直接透传（含 :countTokens、:embedContent）。
var retryPathSuffixes = []string{
	"/chat/completions", "/responses", "/messages",
	":generateContent", ":streamGenerateContent",
}

// isRetryPath 按路径后缀判定；尾部斜杠忽略（/v1/chat/completions/ 也算），
// 转发给上游的路径本身不变。
func isRetryPath(path string) bool {
	path = strings.TrimSuffix(path, "/")
	for _, s := range retryPathSuffixes {
		if strings.HasSuffix(path, s) {
			return true
		}
	}
	return false
}

var hopByHopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Proxy-Connection",
}

const (
	errMsgHTTPNotAllowed = "http upstream not allowed; set allowHttp: true to enable"
	errMsgBodyTooLarge   = "request body too large"
)

// gatewayError 携带 HTTP 状态码，避免引入 errors 包（§1 的 import 集合不含它）。
type gatewayError struct {
	code int
	msg  string
}

func (e *gatewayError) Error() string { return e.msg }

var errHTTPNotAllowed = &gatewayError{code: http.StatusBadRequest, msg: errMsgHTTPNotAllowed}

func errForbidden(host string) error {
	return &gatewayError{code: http.StatusForbidden, msg: "upstream host not allowed: " + host}
}

// ---------------------------------------------------------------------------
// 3. 类型
// ---------------------------------------------------------------------------

type RampConfig struct {
	DelaysMs    []int   `json:"delaysMs"`
	JitterRatio float64 `json:"jitterRatio"`
}

// RequestRule 是一条配置驱动的请求改写规则：match 命中后，把 setBody 的顶层键
// 覆盖进 JSON 请求体、把 setHeaders 的键值 Set 进上游请求头。只改发往上游的请求，
// 不改上游响应；规则本身在启动时全量校验，运行期不会因配置问题中断转发。
type RequestRule struct {
	Name       string                     `json:"name"`
	Match      RuleMatch                  `json:"match"`
	SetBody    map[string]json.RawMessage `json:"setBody"`
	SetHeaders map[string]string          `json:"setHeaders"`
}

// RuleMatch 的字段都是「写了才限制」；upstreamHost 与 path 至少写一个，
// 防止一条空 match 把所有请求都改写。
type RuleMatch struct {
	UpstreamHost string `json:"upstreamHost"`
	Path         string `json:"path"`
	PathMatch    string `json:"pathMatch"` // exact（默认）/ prefix / suffix
	Method       string `json:"method"`
}

type Config struct {
	Listen                   string     `json:"listen"`
	AllowHttp                bool       `json:"allowHttp"`
	AllowedUpstreamHosts     []string   `json:"allowedUpstreamHosts"`
	MaxBodyBytes             int        `json:"maxBodyBytes"`
	LogLevel                 string     `json:"logLevel"`
	NormalRamp               RampConfig `json:"normalRamp"`
	AmbiguousRamp            RampConfig `json:"ambiguousRamp"`
	RetryAfterCapRatio       int        `json:"retryAfterCapRatio"`
	ResponseHeaderTimeoutSec int        `json:"responseHeaderTimeoutSec"`
	// NonStreamResponseHeaderTimeoutSec 用于非流式请求：响应头要等整段回答生成完才出，
	// 需要比流式长得多的上限；0 = 不设上限（只受客户端超时约束）。
	NonStreamResponseHeaderTimeoutSec int `json:"nonStreamResponseHeaderTimeoutSec"`
	// PassthroughResponseHeaderTimeoutSec 用于透传路径（chat / responses / messages 之外的端点）；
	// 0 = 回退到 ResponseHeaderTimeoutSec。图片生成等慢接口可单独调大。
	PassthroughResponseHeaderTimeoutSec int  `json:"passthroughResponseHeaderTimeoutSec"`
	SmallRetryAfterFixed                bool `json:"smallRetryAfterFixed"`
	// Max5xxRetries 是 5xx 状态与网络层错误（连接重置 / DNS / EOF / HTTP2 流错误等）
	// 共用的重试预算；0 = 两者都不重试，-1 = 无限重试（直到成功或客户端断开）。
	Max5xxRetries          int      `json:"max5xxRetries"`
	QuotaExhaustedPatterns []string `json:"quotaExhaustedPatterns"`
	RateLimitPatterns      []string `json:"rateLimitPatterns"`
	// AmbiguousQuotaPatterns 是「像配额、但不确定是否耗尽」的语义信号，命中后走 ambiguousRamp
	// 并继续重试；默认 insufficient_quota。单独成列，避免和「明确配额耗尽」混为一谈。
	AmbiguousQuotaPatterns []string `json:"ambiguousQuotaPatterns"`
	// ResponseBodyIdleTimeoutSec 是响应体读取的空闲超时（两次 Read 之间最长等待）；
	// 0 = 不启用，避免把长时间无输出的 SSE 长流误杀。响应头之后生效。
	ResponseBodyIdleTimeoutSec int `json:"responseBodyIdleTimeoutSec"`
	// RequestRules 按上游 host + 路径 + 方法匹配，命中后改写请求体顶层字段 / 请求头；
	// 未命中的请求保持原样转发（透传路径仍是零缓冲流式转发）。
	RequestRules []RequestRule `json:"requestRules"`
	// ControlEnabled 打开 /__control/ 本地控制台（状态 / 日志尾部 / 优雅停止）。
	// 端点只走回环监听，且 API 请求必须带 X-Control: 1（见 Control.serve）。
	ControlEnabled bool `json:"controlEnabled"`
	// LogFile 非空时日志同时写入该文件（相对 CWD），文件只保留最近 LogMaxLines 行；
	// 空字符串 = 只写 stderr（默认，保持原有行为）。
	LogFile     string `json:"logFile"`
	LogMaxLines int    `json:"logMaxLines"`
}

type Classification int

const (
	ClassRateLimit Classification = iota
	ClassAmbiguousQuota
	ClassQuotaExhausted
	ClassUnclassified
)

func (c Classification) String() string {
	switch c {
	case ClassRateLimit:
		return "rate_limit"
	case ClassAmbiguousQuota:
		return "ambiguous_quota"
	case ClassQuotaExhausted:
		return "quota_exhausted"
	default:
		return "unclassified"
	}
}

type LogLevel int

const (
	LevelDebug LogLevel = iota
	LevelInfo
	LevelWarn
	LevelError
)

// Logger 同时写 stderr、可选的轮转文件与内存环形缓冲：/__control/logs 读的就是
// 这份缓冲，因此日志级别过滤在写入前完成（被过滤的行不会出现在控制台页面上）。
type Logger struct {
	level LogLevel
	out   *log.Logger // nil 时回退到全局 log（测试里的裸 Logger 走这条路径）
	mu    sync.Mutex
	ring  []string
}

func (l *Logger) emit(level LogLevel, prefix, f string, a ...any) {
	if l.level > level {
		return
	}
	msg := fmt.Sprintf(prefix+f, a...)
	if l.out != nil {
		l.out.Print(msg)
	} else {
		log.Print(msg)
	}
	l.record(msg)
}

// record 追加一行到环形缓冲，满了就整体左移一格。用 copy 而非重新切片，
// 保持底层数组复用，避免长期运行时反复分配。
func (l *Logger) record(msg string) {
	line := time.Now().Format("15:04:05") + " " + msg
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.ring) < logRingSize {
		l.ring = append(l.ring, line)
		return
	}
	copy(l.ring, l.ring[1:])
	l.ring[len(l.ring)-1] = line
}

// tail 返回最近 n 行（n 超过现有行数时返回全部）；返回值非 nil，JSON 编码为 []。
func (l *Logger) tail(n int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n > len(l.ring) {
		n = len(l.ring)
	}
	out := make([]string, n)
	copy(out, l.ring[len(l.ring)-n:])
	return out
}

func (l *Logger) Debug(f string, a ...any) { l.emit(LevelDebug, "[DEBUG] ", f, a...) }
func (l *Logger) Info(f string, a ...any)  { l.emit(LevelInfo, "[INFO]  ", f, a...) }
func (l *Logger) Warn(f string, a ...any)  { l.emit(LevelWarn, "[WARN]  ", f, a...) }
func (l *Logger) Error(f string, a ...any) { l.emit(LevelError, "[ERROR] ", f, a...) }

// loggerWriter 把 net/http 的 ErrorLog（handler panic / TLS 握手错误等）接到同一份
// Logger：隐藏窗口启动时 stderr 不可见，只有写进 gateway.log 才能事后排障。
type loggerWriter struct{ logger *Logger }

func (w loggerWriter) Write(p []byte) (int, error) {
	w.logger.Error("%s", strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// newLogger 构造日志器：stderr 恒有输出；logFile 非空时同时写入单文件日志，
// 文件只保留最近 maxLines 行（启动时也会读回旧文件并按上限裁剪）。
// 每次写入都同步落盘，无需 Close。
func newLogger(level LogLevel, logFile string, maxLines int) (*Logger, error) {
	out := io.Writer(os.Stderr)
	if logFile != "" {
		lf, err := newLineFile(logFile, maxLines)
		if err != nil {
			return nil, err
		}
		out = io.MultiWriter(lf, os.Stderr)
	}
	return &Logger{level: level, out: log.New(out, "", log.LstdFlags)}, nil
}

// lineFile 是"单文件 + 固定行数"的日志落地：始终只保留最近 maxLines 行。
// log.Logger 每次 Print 是一次 Write（一行），因此按行裁剪足够准确；文件超过上限时
// 整体重写，体积上限约 maxLines × 单行长度。日志量很低，重写代价可忽略。
type lineFile struct {
	mu       sync.Mutex
	path     string
	maxLines int
	lines    []string
}

func newLineFile(path string, maxLines int) (*lineFile, error) {
	if maxLines < 1 {
		// 0 会让 trim 永远清空缓冲：日志静默丢失，宁可启动时报错。
		return nil, fmt.Errorf("log maxLines must be >= 1, got %d", maxLines)
	}
	// 提前验证可写：父目录不存在 / 文件只读 / 被独占时启动即失败，而不是运行期
	// 静默丢日志——log 包会忽略 Write 返回的错误。
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	w := &lineFile{path: path, maxLines: maxLines}
	// OpenFile 已确保文件存在；仅当它在这两步之间被外部删除时才会 NotExist，按空文件处理。
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		if line != "" {
			w.lines = append(w.lines, line)
		}
	}
	if w.trim() {
		if err := w.flushLocked(); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// trim 丢弃最旧的行，使行数不超过 maxLines；返回是否发生了裁剪。
func (w *lineFile) trim() bool {
	if len(w.lines) <= w.maxLines {
		return false
	}
	w.lines = w.lines[len(w.lines)-w.maxLines:]
	return true
}

func (w *lineFile) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	text := strings.TrimSuffix(string(p), "\n")
	if text == "" {
		return len(p), nil
	}
	for _, line := range strings.Split(text, "\n") {
		w.lines = append(w.lines, line)
	}
	w.trim()
	if err := w.flushLocked(); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *lineFile) flushLocked() error {
	if len(w.lines) == 0 {
		return nil
	}
	return os.WriteFile(w.path, []byte(strings.Join(w.lines, "\n")+"\n"), 0o644)
}

// levelFromString 解析 logLevel 配置值；ok=false 表示非法。合法值集合只在此维护：
// parseLogLevel 对非法值回退 LevelInfo，validateConfig 据此启动报错。
func levelFromString(s string) (LogLevel, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return LevelDebug, true
	case "info":
		return LevelInfo, true
	case "warn":
		return LevelWarn, true
	case "error":
		return LevelError, true
	default:
		return LevelInfo, false
	}
}

func parseLogLevel(s string) LogLevel {
	level, _ := levelFromString(s)
	return level
}

// ---------------------------------------------------------------------------
// 4. HTTP client 构造。流式 / 非流式各一个 client（只差 ResponseHeaderTimeout），
//    main() 构造后经参数传递给 handle / handleChat / handlePassthrough / forwardWithRetry，
//    无包级变量。
// ---------------------------------------------------------------------------

// upstreamClients 按请求是否流式选用：
//   - stream：响应头秒回，可用较短的 ResponseHeaderTimeoutSec 兜底「建连后上游不吭声」；
//   - nonStream：响应头要等整段生成完才出，用 NonStreamResponseHeaderTimeoutSec，
//     否则思考超过 2 分钟的长回答会被误杀成 502；
//   - passthrough：chat / responses / messages 之外的端点，默认复用 stream 超时，
//     可由 PassthroughResponseHeaderTimeoutSec 单独调大（如图片生成）。
type upstreamClients struct {
	stream, nonStream, passthrough *http.Client
}

func newUpstreamClients(streamHeaderTimeout, nonStreamHeaderTimeout time.Duration) *upstreamClients {
	return &upstreamClients{
		stream:      newHTTPClient(streamHeaderTimeout),
		nonStream:   newHTTPClient(nonStreamHeaderTimeout),
		passthrough: newHTTPClient(streamHeaderTimeout),
	}
}

func newHTTPClient(respHeaderTimeout time.Duration) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = respHeaderTimeout
	// DefaultTransport 每个 host 只留 2 条空闲连接：并发 chat 超过 2 时每条新请求都要
	// 重新建连 + TLS 握手。网关的上游数量很少、并发段集中，放大空闲池让突发流量复用连接。
	tr.MaxIdleConnsPerHost = 32
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// ---------------------------------------------------------------------------
// 5. main / 配置
// ---------------------------------------------------------------------------

func defaultConfig() *Config {
	return &Config{
		Listen:               "127.0.0.1:18888",
		AllowHttp:            false,
		AllowedUpstreamHosts: []string{},
		MaxBodyBytes:         16 << 20, // 16MB：带图 / base64 / 超长上下文的请求远超旧的 256KB
		LogLevel:             "info",
		NormalRamp: RampConfig{
			DelaysMs:    []int{2000, 2000, 3000, 3000, 3000, 4500, 4500, 6750, 10000},
			JitterRatio: 0.25,
		},
		AmbiguousRamp: RampConfig{
			DelaysMs:    []int{4000, 6000, 9000, 13500, 20250, 30000},
			JitterRatio: 0.25,
		},
		RetryAfterCapRatio:                  4,
		ResponseHeaderTimeoutSec:            120,
		NonStreamResponseHeaderTimeoutSec:   600, // 与 openai SDK 默认整请求超时 600s 对齐
		PassthroughResponseHeaderTimeoutSec: 0,   // 0 = 回退到 ResponseHeaderTimeoutSec
		SmallRetryAfterFixed:                false,
		Max5xxRetries:                       0,  // 默认不重试 5xx / 网络错误
		ResponseBodyIdleTimeoutSec:          0,  // 默认不启用，避免误杀长空闲 SSE
		LogFile:                             "", // 默认只写 stderr；shipped config.json 写 gateway.log
		LogMaxLines:                         100,
		QuotaExhaustedPatterns: []string{
			"credit_balance_exhausted",
			"organization_usage_limit_exceeded",
			"organization_spend_limit_exceeded",
			"project_spend_limit_exceeded",
			"daily usage limit exceeded",
		},
		RateLimitPatterns: []string{
			"rate_limit_exceeded",
			"token_rate_limit_exceeded",
			"ip_rate_limit_exceeded",
			"concurrency_rate_limit_exceeded",
			"tpm exhausted",
			"rpm exhausted",
		},
		AmbiguousQuotaPatterns: []string{"insufficient_quota"},
	}
}

func loadConfig(path string) (*Config, error) {
	cfg := defaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read config %q: %w", path, err)
	}
	// json.Decoder.Decode 只消费第一个 JSON 值，尾随垃圾 / 第二个对象 / 顶层 null
	// 都会被静默接受；这里显式要求「单个 JSON 对象」，与「拼写错误启动即报错」一致。
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("invalid config %q: top-level JSON value must be an object", path)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields() // 键名拼错直接启动失败，与「不静默回退默认值」的设计一致
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("invalid config %q: %w", path, err)
	}
	// JSON null 解码进已有结构体时会静默保留默认值，容易把配置错误伪装成成功。
	// 只检查顶层字段；setBody 的任意 JSON 值（包括 null）仍是合法规则内容。
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, fmt.Errorf("invalid config %q: %w", path, err)
	}
	for name, value := range fields {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, fmt.Errorf("invalid config %q: field %q must not be null", path, name)
		}
	}
	var extra json.RawMessage
	switch err := dec.Decode(&extra); err {
	case io.EOF:
		// 正常：第一个对象之后只有空白。
	case nil:
		return nil, fmt.Errorf("invalid config %q: multiple top-level JSON values", path)
	default:
		return nil, fmt.Errorf("invalid config %q: trailing data after JSON object: %w", path, err)
	}

	if v := os.Getenv("LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		cfg.LogLevel = v
	}

	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func validateConfig(cfg *Config) error {
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", cfg.Listen, err)
	}
	if !isLoopbackHost(host) {
		return fmt.Errorf("listen host %q is not loopback: only 127.0.0.1 / ::1 / localhost allowed", host)
	}
	if cfg.MaxBodyBytes < 1024 {
		return fmt.Errorf("maxBodyBytes must be >= 1024, got %d", cfg.MaxBodyBytes)
	}
	if cfg.RetryAfterCapRatio < 1 || cfg.RetryAfterCapRatio > maxRetryAfterCapRatio {
		return fmt.Errorf("retryAfterCapRatio must be in [1,%d], got %d", maxRetryAfterCapRatio, cfg.RetryAfterCapRatio)
	}
	if cfg.ResponseHeaderTimeoutSec < 1 {
		return fmt.Errorf("responseHeaderTimeoutSec must be >= 1, got %d", cfg.ResponseHeaderTimeoutSec)
	}
	if int64(cfg.ResponseHeaderTimeoutSec) > maxTimeoutSeconds {
		return fmt.Errorf("responseHeaderTimeoutSec must be <= %d, got %d", maxTimeoutSeconds, cfg.ResponseHeaderTimeoutSec)
	}
	if cfg.NonStreamResponseHeaderTimeoutSec < 0 {
		return fmt.Errorf("nonStreamResponseHeaderTimeoutSec must be >= 0 (0 = unlimited), got %d", cfg.NonStreamResponseHeaderTimeoutSec)
	}
	if int64(cfg.NonStreamResponseHeaderTimeoutSec) > maxTimeoutSeconds {
		return fmt.Errorf("nonStreamResponseHeaderTimeoutSec must be <= %d, got %d", maxTimeoutSeconds, cfg.NonStreamResponseHeaderTimeoutSec)
	}
	if cfg.Max5xxRetries < -1 {
		return fmt.Errorf("max5xxRetries must be >= -1 (-1 = unlimited), got %d", cfg.Max5xxRetries)
	}
	if cfg.PassthroughResponseHeaderTimeoutSec < 0 {
		return fmt.Errorf("passthroughResponseHeaderTimeoutSec must be >= 0 (0 = fallback to responseHeaderTimeoutSec), got %d", cfg.PassthroughResponseHeaderTimeoutSec)
	}
	if int64(cfg.PassthroughResponseHeaderTimeoutSec) > maxTimeoutSeconds {
		return fmt.Errorf("passthroughResponseHeaderTimeoutSec must be <= %d, got %d", maxTimeoutSeconds, cfg.PassthroughResponseHeaderTimeoutSec)
	}
	if cfg.ResponseBodyIdleTimeoutSec < 0 {
		return fmt.Errorf("responseBodyIdleTimeoutSec must be >= 0 (0 = disabled), got %d", cfg.ResponseBodyIdleTimeoutSec)
	}
	if int64(cfg.ResponseBodyIdleTimeoutSec) > maxTimeoutSeconds {
		return fmt.Errorf("responseBodyIdleTimeoutSec must be <= %d, got %d", maxTimeoutSeconds, cfg.ResponseBodyIdleTimeoutSec)
	}
	// 空 pattern 会让 matchesAny 的 strings.Contains(haystack, "") 恒为真：
	// 例如 quotaExhaustedPatterns 里一个 "" 就把所有 429 判成配额耗尽、直接停掉重试。
	// 这里同时 TrimSpace，避免纯空格 pattern 在运行期静默命中。
	for _, group := range []struct {
		name     string
		patterns []string
	}{
		{"quotaExhaustedPatterns", cfg.QuotaExhaustedPatterns},
		{"rateLimitPatterns", cfg.RateLimitPatterns},
		{"ambiguousQuotaPatterns", cfg.AmbiguousQuotaPatterns},
	} {
		for i, p := range group.patterns {
			p = strings.TrimSpace(p)
			if p == "" {
				return fmt.Errorf("%s[%d] must not be empty", group.name, i)
			}
			group.patterns[i] = p
		}
	}
	if cfg.LogFile != "" {
		if cfg.LogMaxLines < 1 || cfg.LogMaxLines > 10000 {
			return fmt.Errorf("logMaxLines must be in [1,10000] when logFile is set, got %d", cfg.LogMaxLines)
		}
	}
	if _, ok := levelFromString(cfg.LogLevel); !ok {
		return fmt.Errorf("logLevel must be debug/info/warn/error, got %q", cfg.LogLevel)
	}
	for i, h := range cfg.AllowedUpstreamHosts {
		if !validBareHostname(h) {
			// 「https://api.example.com」这类条目经 normalizeHost 会归一成 "https"，
			// 静默变成永不匹配的死规则，故启动即拒收。
			return fmt.Errorf("allowedUpstreamHosts[%d] %q must be a bare hostname (no scheme or path)", i, h)
		}
	}
	for name, ramp := range map[string]RampConfig{
		"normalRamp":    cfg.NormalRamp,
		"ambiguousRamp": cfg.AmbiguousRamp,
	} {
		if len(ramp.DelaysMs) == 0 {
			return fmt.Errorf("%s.delaysMs must not be empty", name)
		}
		for _, v := range ramp.DelaysMs {
			// 上限不只是「太慢」：time.Duration(v) * time.Millisecond 溢出为负后，
			// sleepWithContext 会立即放行，重试循环变成热循环。
			if v <= 0 || v > maxRampDelayMs {
				return fmt.Errorf("%s.delaysMs values must be in [1,%d] ms, got %d", name, maxRampDelayMs, v)
			}
		}
		if ramp.JitterRatio < 0 || ramp.JitterRatio > 1 {
			return fmt.Errorf("%s.jitterRatio must be in [0,1], got %v", name, ramp.JitterRatio)
		}
	}
	if err := validateRequestRules(cfg.RequestRules); err != nil {
		return err
	}
	return nil
}

// validBareHostname 判定 host 是否为不带 scheme / 路径 / userinfo 的裸主机名；
// allowedUpstreamHosts 与 requestRules.match.upstreamHost 共用同一口径。
func validBareHostname(h string) bool {
	t := strings.TrimSpace(h)
	if t == "" || strings.ContainsAny(t, "/?#@,\\") || strings.ContainsAny(t, " \t\r\n") {
		return false
	}

	// 带方括号的 IPv6，可附加 :port。
	if strings.HasPrefix(t, "[") {
		end := strings.IndexByte(t, ']')
		if end < 0 {
			return false
		}
		ip := t[1:end]
		if zone := strings.IndexByte(ip, '%'); zone >= 0 {
			if zone == len(ip)-1 {
				return false
			}
			ip = ip[:zone]
		}
		if !strings.Contains(ip, ":") || net.ParseIP(ip) == nil {
			return false
		}
		rest := t[end+1:]
		return rest == "" || (strings.HasPrefix(rest, ":") && validPort(rest[1:]))
	}

	// 裸 IPv6 不带方括号，不能再用 host:port 解析。
	if strings.Count(t, ":") > 1 {
		return net.ParseIP(t) != nil
	}
	if host, port, err := net.SplitHostPort(t); err == nil {
		return validPort(port) && validDNSHostname(host)
	}
	return validDNSHostname(t)
}

func validPort(port string) bool {
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535
}

func validDNSHostname(host string) bool {
	if net.ParseIP(host) != nil {
		return true
	}
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
				(r >= '0' && r <= '9') || r == '-' || unicode.IsLetter(r) || unicode.IsDigit(r) {
				continue
			}
			return false
		}
	}
	return true
}

// forbiddenRuleHeaders 是规则不得注入的请求头：前三个由 net/http 按 body 自动计算，
// 注入会与真实 body 长度冲突；Accept-Encoding 在重试路径会被网关删除（网关要拿明文做
// 分类），注入了也不生效；其余是逐跳头，代理不得转发。
var forbiddenRuleHeaders = map[string]bool{
	"Host":                true,
	"Content-Length":      true,
	"Transfer-Encoding":   true,
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Upgrade":             true,
	"Proxy-Connection":    true,
	"Expect":              true,
	"Accept-Encoding":     true,
}

// validRuleName 限制规则名只能由字母数字与 . _ - 组成：规则名会进 key=value 日志，
// 含空格/引号会破坏日志解析，也便于在 config 里肉眼定位。
func validRuleName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

// validHeaderName 按 RFC 7230 token 字符集校验（tchar = 字母数字与 !#$%&'*+-.^_`|~）。
// 名字里混入空格、冒号或非 ASCII 会让 net/http 在发请求时才报错（502），故启动即拦。
func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

func validHeaderValue(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '\t' || (b >= 0x20 && b != 0x7f) {
			continue
		}
		return false
	}
	return true
}

// validateRequestRules 在启动时把「运行期会静默失效」的规则拦下来：空名/重名、空 match、
// 非法 pathMatch、非法 JSON 值、注入传输层头。错误前缀 requestRules[i] 便于定位。
func validateRequestRules(rules []RequestRule) error {
	seen := make(map[string]bool, len(rules))
	for i, rule := range rules {
		prefix := fmt.Sprintf("requestRules[%d]", i)
		if !validRuleName(rule.Name) {
			return fmt.Errorf("%s.name %q must be non-empty and contain only letters, digits, '.', '_' or '-'", prefix, rule.Name)
		}
		if seen[rule.Name] {
			return fmt.Errorf("%s.name %q is duplicated", prefix, rule.Name)
		}
		seen[rule.Name] = true

		if rule.Match.UpstreamHost == "" && rule.Match.Path == "" {
			return fmt.Errorf("%s.match must set upstreamHost or path", prefix)
		}
		if h := rule.Match.UpstreamHost; h != "" && !validBareHostname(h) {
			return fmt.Errorf("%s.match.upstreamHost %q must be a bare hostname (no scheme or path)", prefix, h)
		}
		if p := rule.Match.Path; p != "" {
			if !strings.HasPrefix(p, "/") {
				return fmt.Errorf("%s.match.path %q must start with '/'", prefix, p)
			}
			switch rule.Match.PathMatch {
			case "", "exact", "prefix", "suffix":
			default:
				return fmt.Errorf("%s.match.pathMatch must be exact/prefix/suffix, got %q", prefix, rule.Match.PathMatch)
			}
		} else if rule.Match.PathMatch != "" {
			return fmt.Errorf("%s.match.pathMatch requires match.path", prefix)
		}
		if m := rule.Match.Method; strings.ContainsAny(m, " \t\r\n") {
			return fmt.Errorf("%s.match.method %q must not contain whitespace", prefix, m)
		}
		if len(rule.SetBody) == 0 && len(rule.SetHeaders) == 0 {
			return fmt.Errorf("%s must set setBody or setHeaders", prefix)
		}
		for k, v := range rule.SetBody {
			if strings.TrimSpace(k) == "" {
				return fmt.Errorf("%s.setBody has an empty key", prefix)
			}
			if !json.Valid(v) {
				return fmt.Errorf("%s.setBody[%q] is not valid JSON", prefix, k)
			}
		}
		seenHeaders := make(map[string]bool, len(rule.SetHeaders))
		for name, value := range rule.SetHeaders {
			if !validHeaderName(name) {
				return fmt.Errorf("%s.setHeaders has an invalid header name %q", prefix, name)
			}
			if !validHeaderValue(value) {
				// 除 CR/LF 外的控制字符也会被 net/http 在发送时拒绝，导致命中请求全部 502。
				return fmt.Errorf("%s.setHeaders[%q] contains an invalid control character", prefix, name)
			}
			canonical := http.CanonicalHeaderKey(name)
			if seenHeaders[canonical] {
				// 大小写不同的同名头会落到同一个 canonical key，最终谁生效取决于 map 遍历顺序。
				return fmt.Errorf("%s.setHeaders has duplicate header %q (case-insensitive)", prefix, name)
			}
			seenHeaders[canonical] = true
			if forbiddenRuleHeaders[canonical] {
				return fmt.Errorf("%s.setHeaders must not inject %q (computed or hop-by-hop header)", prefix, name)
			}
		}
	}
	return nil
}

func main() {
	configPath := flag.String("config", "config.json", "path to config file (relative to CWD)")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("llm-retry-gateway %s\n", version)
		return
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	// 先 bind，再建 logger：端口被占用时必须在创建/裁剪 gateway.log 之前失败，
	// 否则第二个实例会读走运行实例的日志快照并整文件重写，互相覆盖。
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}

	logger, err := newLogger(parseLogLevel(cfg.LogLevel), cfg.LogFile, cfg.LogMaxLines)
	if err != nil {
		_ = ln.Close()
		log.Fatalf("logger error: %v", err)
	}
	logger.Info("llm-retry-gateway %s starting (config=%s)", version, *configPath)
	if cfg.LogFile != "" {
		logger.Info("log file %s (max_lines=%d)", cfg.LogFile, cfg.LogMaxLines)
	}
	if cfg.Max5xxRetries > 20 {
		// 50 会被完整执行（没有 20 的硬上限）；但总重试窗口可能超过客户端/SDK 的
		// 整请求 timeout，表现为「只重试了 ~20 次」——提前提示，避免误判成配置被截断。
		logger.Warn("max5xxRetries=%d is honored (no 20 cap); if retries stop early, check the client/SDK request timeout", cfg.Max5xxRetries)
	}

	if len(cfg.AllowedUpstreamHosts) == 0 {
		logger.Warn("allowedUpstreamHosts is empty; gateway will forward to ANY host including internal network. Set it to a whitelist if this machine is shared.")
	}

	streamHeaderTimeout := time.Duration(cfg.ResponseHeaderTimeoutSec) * time.Second
	nonStreamHeaderTimeout := time.Duration(cfg.NonStreamResponseHeaderTimeoutSec) * time.Second
	passthroughHeaderTimeout := streamHeaderTimeout
	if cfg.PassthroughResponseHeaderTimeoutSec > 0 {
		passthroughHeaderTimeout = time.Duration(cfg.PassthroughResponseHeaderTimeoutSec) * time.Second
	}

	// 按配置构造上游 client，经参数传递给各 handler，不使用包级变量。
	clients := newUpstreamClients(streamHeaderTimeout, nonStreamHeaderTimeout)
	clients.passthrough = newHTTPClient(passthroughHeaderTimeout)
	logger.Info("response_header_timeout stream=%s non_stream=%s passthrough=%s",
		streamHeaderTimeout, nonStreamHeaderTimeout, passthroughHeaderTimeout)

	ctl := newControl(cfg, *configPath, logger)
	if ctl.enabled {
		logger.Info("control endpoints enabled: http://%s/__control/", cfg.Listen)
	}

	// baseCtx 是所有请求 ctx 的父：优雅停止超时后取消它，在途的 429 / 5xx 重试循环与流式转发
	// 会立刻收手，而不是靠 os.Exit 硬切（硬切会把正常停止记成 exit 1，还可能切断正在写的响应）。
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()

	srv := &http.Server{
		Addr: cfg.Listen,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handle(w, r, cfg, logger, clients, ctl)
		}),
		ReadHeaderTimeout: 10 * time.Second,
		// 只设 IdleTimeout（空闲 keep-alive 连接回收）；不设 ReadTimeout：它把长请求体的上传
		// 也算进总预算，回环场景只会误伤大请求，慢头发送已由 ReadHeaderTimeout 兜住。
		IdleTimeout: 90 * time.Second,
		BaseContext: func(net.Listener) context.Context { return baseCtx },
		ErrorLog:    log.New(loggerWriter{logger}, "", 0),
	}

	errCh := make(chan error, 1)
	go func() {
		// bind 已成功，此时打印 listening 不会再出现「先报监听成功、再报 bind 失败」。
		logger.Info("listening on %s", ln.Addr())
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	exitCode := 0
	select {
	case sig := <-sigCh:
		logger.Info("received signal %v, shutting down...", sig)
	case <-ctl.done:
		logger.Info("shutdown requested from control endpoint")
	case err := <-errCh:
		logger.Error("server error: %v", err)
		exitCode = 1
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownGrace)
	shutdownErr := srv.Shutdown(shutdownCtx)
	cancelShutdown()
	if shutdownErr != nil {
		// 收尾窗口内没排空：典型是 429 无限重试或长流。取消 baseCtx 让在途 handler 立即返回，
		// 再给 1 秒退场——这是「停止网关」的预期行为，不是故障，退出码保持 0。
		logger.Warn("shutdown grace expired, cancelling in-flight requests: %v", shutdownErr)
		cancelBase()
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), time.Second)
		if err := srv.Shutdown(drainCtx); err != nil {
			logger.Warn("in-flight requests still running after cancel: %v", err)
		}
		cancelDrain()
	}
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

// ---------------------------------------------------------------------------
// 6. 请求处理
// ---------------------------------------------------------------------------

func handle(w http.ResponseWriter, r *http.Request, cfg *Config, logger *Logger, clients *upstreamClients, ctl *Control) {
	// Host 校验（防 DNS rebinding）：恶意页面能把域名 DNS 指到 127.0.0.1 让请求到达网关，
	// 但浏览器禁止 JS 伪造 Host 头——非回环 Host 必是 rebinding/伪造，直接拒收。
	if !isLoopbackHost(r.Host) {
		msg := fmt.Sprintf("untrusted request host %q; possible DNS rebinding, rejected", r.Host)
		logger.Warn("%s", msg)
		writeJSONError(w, http.StatusMisdirectedRequest, msg)
		return
	}
	if isControlPath(r.URL.Path) {
		ctl.serve(w, r)
		return
	}
	ctl.requests.Add(1)
	u, err := extractUpstreamURL(r, cfg)
	if err != nil {
		if ge, ok := err.(*gatewayError); ok {
			writeJSONError(w, ge.code, ge.msg)
		} else {
			writeJSONError(w, http.StatusBadRequest, err.Error())
		}
		return
	}
	if isRetryPath(u.Path) {
		if !requireMethod(w, r, http.MethodPost) {
			return
		}
		handleChat(w, r, u, cfg, logger, clients)
	} else {
		handlePassthrough(w, r, u, cfg, logger, clients.passthrough)
	}
}

func extractUpstreamURL(r *http.Request, cfg *Config) (*url.URL, error) {
	// 优先原始 RequestURI（保留 // 与字面 :）；HTTP/2 下 RequestURI 为空，回退 EscapedPath 拼上 RawQuery。
	raw := r.RequestURI
	if raw == "" {
		raw = r.URL.EscapedPath()
		if r.URL.RawQuery != "" {
			raw += "?" + r.URL.RawQuery
		}
	}

	switch {
	case strings.HasPrefix(raw, "/https://"):
	case strings.HasPrefix(raw, "/http://"):
		if !cfg.AllowHttp {
			return nil, errHTTPNotAllowed
		}
	default:
		return nil, fmt.Errorf("missing upstream URL, expected path like /https://host/v1/...")
	}

	// 剥掉首个 / 得到完整上游 URL（query 原样保留），交 url.Parse 拆解。
	u, err := url.Parse(raw[1:])
	if err != nil {
		return nil, err
	}
	if u.Host == "" {
		return nil, fmt.Errorf("missing host in upstream URL")
	}

	if len(cfg.AllowedUpstreamHosts) > 0 {
		host := normalizeHost(u.Hostname())
		allowed := false
		for _, h := range cfg.AllowedUpstreamHosts {
			if host == normalizeHost(h) {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil, errForbidden(u.Hostname())
		}
	}
	return u, nil
}

func normalizeHost(h string) string {
	h = strings.TrimSpace(strings.ToLower(h))
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	h = strings.Trim(h, "[]")
	return strings.TrimSuffix(h, ".")
}

// isLoopbackHost 判断 Host 头是否指向本机（回环三兄弟，端口可任意）。
// 与 validateConfig 的 listen 校验语义一致，但放行整个回环组，
// 避免「listen 配 127.0.0.1 而客户端用 localhost」的误杀。
func isLoopbackHost(h string) bool {
	switch normalizeHost(h) {
	case "127.0.0.1", "::1", "localhost":
		return true
	}
	return false
}

// isStreamRequest 按请求体的 "stream": true 判定——OpenAI（/chat/completions、/responses）
// 与 Anthropic（/messages）字段名一致。解析失败 / 字段缺省按非流式处理（拿更长的超时，只会更安全）。
// Gemini / Vertex 的流式标志不在这里：它用 query 的 alt=sse，由 wantsStream 一并判定。
func isStreamRequest(body []byte) bool {
	var v struct {
		Stream bool `json:"stream"`
	}
	_ = json.Unmarshal(body, &v)
	return v.Stream
}

// wantsStream 判定客户端是否要求流式：body 的 "stream": true（OpenAI / Anthropic），
// 或 Gemini / Vertex 的 ?alt=sse。只有判定为流式才用较短的 responseHeaderTimeoutSec；
// 其余（含不带 alt=sse 的 :streamGenerateContent，上游回 JSON 数组）按非流式拿更长超时。
func wantsStream(body []byte, u *url.URL) bool {
	return isStreamRequest(body) || strings.EqualFold(u.Query().Get("alt"), "sse")
}

// matchRules 返回按配置顺序命中的所有规则；host 经 normalizeHost 归一（大小写/端口/尾点），
// path 大小写敏感，method 大小写不敏感。match 里的空字段表示不限制。
func matchRules(rules []RequestRule, host, path, method string) []*RequestRule {
	host = normalizeHost(host)
	var matched []*RequestRule
	for i := range rules {
		rule := &rules[i]
		if h := rule.Match.UpstreamHost; h != "" && normalizeHost(h) != host {
			continue
		}
		if p := rule.Match.Path; p != "" {
			switch rule.Match.PathMatch {
			case "prefix":
				if !strings.HasPrefix(path, p) {
					continue
				}
			case "suffix":
				if !strings.HasSuffix(path, p) {
					continue
				}
			default: // exact
				if path != p {
					continue
				}
			}
		}
		if m := rule.Match.Method; m != "" && !strings.EqualFold(m, method) {
			continue
		}
		matched = append(matched, rule)
	}
	return matched
}

// rulesNeedBody 判断命中规则里是否有需要改请求体的：只注入请求头的规则
// 可以让透传路径保持零缓冲转发。
func rulesNeedBody(rules []*RequestRule) bool {
	for _, rule := range rules {
		if len(rule.SetBody) > 0 {
			return true
		}
	}
	return false
}

// rewriteBody 把命中规则的 setBody 顶层键覆盖进 JSON 对象并重新编码；键序会按
// json.Marshal 的字典序重排、空白被压缩，仅影响命中的请求。body 不是 JSON 对象
// （数组 / 字符串 / 非法 JSON）时返回错误，由调用方保留原 body 继续转发。
func rewriteBody(body []byte, rules []*RequestRule) ([]byte, int, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, 0, err
	}
	if obj == nil { // body 为字面量 null：当作空对象处理
		obj = make(map[string]json.RawMessage)
	}
	injected := 0
	for _, rule := range rules {
		for k, v := range rule.SetBody {
			obj[k] = v
			injected++
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return body, 0, err
	}
	return out, injected, nil
}

// applyBodyRules 把命中规则的 setBody 应用到已缓冲的 body；改写失败只记 Warn 并
// 返回原 body（ok=false），调用方据此保持原样转发、不更新 ContentLength。
func applyBodyRules(body []byte, rules []*RequestRule, logger *Logger, reqID string) ([]byte, int, bool) {
	out, injected, err := rewriteBody(body, rules)
	if err != nil {
		logger.Warn("req=%s rewrite body skipped: %v", reqID, err)
		return body, 0, false
	}
	return out, injected, true
}

// applyRuleHeaders 用 Set 覆盖写入规则头：同名头只保留规则值，重复执行结果不变。
// 必须在 prepareUpstreamHeader 之后调用，否则逐跳头清理会删掉注入项。
func applyRuleHeaders(h http.Header, rules []*RequestRule) int {
	n := 0
	for _, rule := range rules {
		for k, v := range rule.SetHeaders {
			h.Set(k, v)
			n++
		}
	}
	return n
}

// ruleNames 拼接规则名用于日志（名字字符集不含逗号，join 后无歧义）。
func ruleNames(rules []*RequestRule) string {
	names := make([]string, 0, len(rules))
	for _, rule := range rules {
		names = append(names, rule.Name)
	}
	return strings.Join(names, ",")
}

func handleChat(w http.ResponseWriter, r *http.Request, u *url.URL, cfg *Config, logger *Logger, clients *upstreamClients) {
	ctx := r.Context()
	reqID := newRequestID()

	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, int64(cfg.MaxBodyBytes)+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(bodyBytes) > cfg.MaxBodyBytes {
		// 排空最多 1MB 剩余 body，让客户端发完并读到 413（否则客户端可能先收到连接重置）；
		// 超过 1MB 的超大 body 仍会触发 RST，可接受。
		_, _ = io.CopyN(io.Discard, r.Body, 1<<20)
		writeJSONError(w, http.StatusRequestEntityTooLarge, errMsgBodyTooLarge)
		return
	}

	// 命中规则才改写：body 已缓冲，直接覆盖顶层键；headers 先 Clone 再注入，
	// 不污染客户端请求头 map。重试循环复用改写后的 body，注入只发生一次。
	rules := matchRules(cfg.RequestRules, u.Hostname(), u.Path, r.Method)
	header := r.Header
	bodyKeys, headerKeys := 0, 0
	if len(rules) > 0 {
		if rulesNeedBody(rules) {
			// 改写失败时 applyBodyRules 返回原 body 并已打 Warn；重试循环照常转发原样 body，
			// 不需要回滚，故这里忽略 ok。
			bodyBytes, bodyKeys, _ = applyBodyRules(bodyBytes, rules, logger, reqID)
		}
		header = r.Header.Clone()
		// 先把客户端 Connection / Proxy-Connection 里的 token 清掉，再注入规则头：
		// 否则 forwardWithRetry 里的 prepareUpstreamHeader 会按 token 删掉同名规则头。
		delHopByHop(header)
		headerKeys = applyRuleHeaders(header, rules)
		logger.Info("req=%s rule=%q body_keys=%d header_keys=%d", reqID, ruleNames(rules), bodyKeys, headerKeys)
	}

	client := clients.stream
	if !wantsStream(bodyBytes, u) {
		client = clients.nonStream
	}
	resp, err := forwardWithRetry(ctx, u.String(), bodyBytes, header, cfg, logger, reqID, client)
	if err != nil {
		writeUpstreamFailure(w, ctx, logger, reqID, err)
		return
	}
	if cfg.ResponseBodyIdleTimeoutSec > 0 {
		resp.Body = newIdleTimeoutBody(resp.Body, time.Duration(cfg.ResponseBodyIdleTimeoutSec)*time.Second)
	}
	defer resp.Body.Close()

	streamResponse(ctx, w, resp, logger, reqID)
}

func handlePassthrough(w http.ResponseWriter, r *http.Request, u *url.URL, cfg *Config, logger *Logger, client *http.Client) {
	ctx := r.Context()
	reqID := newRequestID()

	rules := matchRules(cfg.RequestRules, u.Hostname(), u.Path, r.Method)
	body := io.Reader(r.Body)
	contentLength := r.ContentLength
	bodyKeys, headerKeys := 0, 0
	if rulesNeedBody(rules) {
		// 只有命中且要改 body 才缓冲；未命中的请求仍是零缓冲流式转发。
		buf, err := io.ReadAll(io.LimitReader(r.Body, int64(cfg.MaxBodyBytes)+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		if len(buf) > cfg.MaxBodyBytes {
			// 超限不注入、原样转发：已读前缀拼回剩余流，不因规则把大请求打坏。
			logger.Warn("req=%s rewrite body skipped: exceeds maxBodyBytes (%d)", reqID, cfg.MaxBodyBytes)
			body = io.MultiReader(bytes.NewReader(buf), r.Body)
		} else {
			rewritten, n, ok := applyBodyRules(buf, rules, logger, reqID)
			body = bytes.NewReader(rewritten)
			bodyKeys = n
			if ok {
				contentLength = int64(len(rewritten))
			}
		}
	}

	req, err := http.NewRequestWithContext(ctx, r.Method, u.String(), body)
	if err != nil {
		writeUpstreamFailure(w, ctx, logger, reqID, err)
		return
	}
	req.ContentLength = contentLength // 显式设置，避免请求体退化成 chunked

	prepareUpstreamHeader(req.Header, r.Header)
	if len(rules) > 0 {
		// 注入放在 prepareUpstreamHeader 之后，避免逐跳头清理把规则头删掉。
		headerKeys = applyRuleHeaders(req.Header, rules)
		logger.Info("req=%s rule=%q body_keys=%d header_keys=%d", reqID, ruleNames(rules), bodyKeys, headerKeys)
	}

	resp, err := client.Do(req)
	if err != nil {
		writeUpstreamFailure(w, ctx, logger, reqID, err)
		return
	}
	suppressRedirect(resp, logger, reqID, 1)
	if cfg.ResponseBodyIdleTimeoutSec > 0 {
		resp.Body = newIdleTimeoutBody(resp.Body, time.Duration(cfg.ResponseBodyIdleTimeoutSec)*time.Second)
	}
	defer resp.Body.Close()

	streamResponse(ctx, w, resp, logger, reqID)
}

// redactedURLString 移除 userinfo 与 query，避免 URL 中的密码 / API Key 进入日志和错误响应。
func redactedURLString(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "[invalid upstream URL]"
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func sanitizedUpstreamError(err error) error {
	if urlErr, ok := err.(*url.Error); ok {
		clone := *urlErr
		clone.URL = redactedURLString(urlErr.URL)
		return &clone
	}
	return err
}

// writeUpstreamFailure 透传 / 重试两条路径共用的上游失败出口：客户端已断（ctx 取消）
// 不写任何响应、静默返回；否则记 Warn 并回 502。刻意不带 X-Should-Retry——网关已用尽
// 重试预算仍然失败，SDK 自己的 max_retries 是最后的兜底。
func writeUpstreamFailure(w http.ResponseWriter, ctx context.Context, logger *Logger, reqID string, err error) {
	if ctx.Err() != nil {
		return // 客户端已断，不写任何响应
	}
	safeErr := sanitizedUpstreamError(err)
	logger.Warn("req=%s upstream request failed: %v", reqID, safeErr)
	writeJSONError(w, http.StatusBadGateway, "upstream request failed: "+safeErr.Error())
}

// ---------------------------------------------------------------------------
// 7. 重试循环
// ---------------------------------------------------------------------------

// isGatewayFailure 判定「链路层/网关层故障」：502/503/504（标准网关错误）
// + Cloudflare 52x 家族 520–526（非 RFC 标准码，Go 标准库无对应常量；524 语义同 504）
// + Anthropic 529（overloaded_error）。
//
// 注意：502/504 可能在源站已经执行完请求、只是响应没回来时发生；重放 POST 可能让
// 非幂等接口重复生成/重复计费。这与网络层错误是同一类风险，网关默认重试是可用性
// 取舍，不是「重放绝对安全」。对计费敏感的非幂等端点，把 max5xxRetries 设为 0。
// 应用层故障（500 等）不在其列——重试确定性的 bug 毫无意义，保持原样透传。
func isGatewayFailure(code int) bool {
	switch code {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, 529:
		return true
	}
	return code >= 520 && code <= 526
}

// readBodySnippet 读取 429 / 5xx 响应体的截断副本（上限 max429BodyBytes），供 429 分类
// 与 5xx HTML 检测共用；读体中断时副本可能缺关键 pattern，留痕便于排障。读完即关 body。
func readBodySnippet(resp *http.Response, logger *Logger, reqID string, attempt int, idleTimeout time.Duration) ([]byte, bool) {
	// body 读取可能卡住（上游发完 header 后不吐 body）；错误响应也必须有界，
	// 否则重试循环会永远停在读 429/5xx body 上。0 表示不启用空闲超时。
	var body io.ReadCloser = resp.Body
	if idleTimeout > 0 {
		body = newIdleTimeoutBody(body, idleTimeout)
	}
	defer body.Close()

	snippet, truncated, err := readLimited(body, max429BodyBytes)
	if err != nil {
		logger.Warn("req=%s attempt=%d upstream body read error: %v", reqID, attempt, err)
	}
	return snippet, truncated
}

// forwardWithRetry 主循环骨架：429 无限重试（分类驱动退避）；网关层 5xx 与网络层错误
// 共用重试预算（-1 = 无限），5xx 耗尽后拦截包装（见 retryGatewayFailure / retryNetworkFailure /
// wrapGatewayFailure）；其余状态码原样返回。
func forwardWithRetry(ctx context.Context, upstreamURL string, bodyBytes []byte,
	originalHeader http.Header, cfg *Config, logger *Logger, reqID string, client *http.Client) (*http.Response, error) {

	attempt := 0
	rampIndex := 0
	// 5xx 状态与网络层错误共用的重试预算，独立于 429 的无限重试：同一请求无论怎样
	// 混合失败，总尝试次数 = 1 + Max5xxRetries（-1 时无上限，直到客户端断开），
	// 退避曲线也连续共用。
	hardRetries := 0
	logURL := redactedURLString(upstreamURL)

	for {
		attempt++
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, upstreamURL, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, err
		}

		prepareUpstreamHeader(req.Header, originalHeader)
		// 客户端自带 Accept-Encoding 时 Transport 不透明解压，429 分类 / 5xx HTML 检测拿到的会是压缩字节
		// （压缩的配额耗尽 429 → 无限重试；压缩的 524 HTML → 漏到 agent）。删掉后 Transport 自行协商
		// gzip 并透明解压，网关始终读到明文。
		req.Header.Del("Accept-Encoding")
		// Authorization 已在 originalHeader 中，prepareUpstreamHeader 已原样复制透传。

		resp, err := client.Do(req)
		if ctx.Err() != nil {
			if resp != nil {
				resp.Body.Close()
			}
			return nil, ctx.Err()
		}
		if err != nil {
			// 网络层错误（连接重置/拒绝、DNS 失败、HTTP2 流错误、EOF）：与 5xx 共用同一份
			// 重试预算和退避曲线。Do 报错 = 响应头未到，agent 尚未收到任何字节，重放不可见；
			// 唯一代价是上游可能已执行过一次（免费站可接受，OpenAI SDK 对连接错误同样重试）。
			retried, retryErr := retryNetworkFailure(ctx, err, &rampIndex, &hardRetries, cfg, logger, reqID, attempt)
			if retryErr != nil {
				return nil, retryErr // agent 已断：静默收手
			}
			if retried {
				continue
			}
			return nil, err // 预算耗尽：交给 writeUpstreamFailure 回 502
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			bodySnippet, truncated := readBodySnippet(resp, logger, reqID, attempt,
				time.Duration(cfg.ResponseBodyIdleTimeoutSec)*time.Second)

			class := classify(bodySnippet, resp.Header, cfg)
			logger.Info("req=%s attempt=%d status=429 class=%v retry_after=%q upstream=%s",
				reqID, attempt, class, resp.Header.Get("Retry-After"), logURL)

			if class == ClassQuotaExhausted {
				if truncated { // 命中截断上限：透传副本可能不再是合法 JSON
					logger.Warn("req=%s quota_exhausted body truncated at %d bytes", reqID, max429BodyBytes)
				}
				logger.Info("req=%s quota_exhausted final=passthrough", reqID)
				return buildSyntheticResponse(resp, bodySnippet), nil
			}

			ramp := rampFor(class, cfg)
			capped := capRetryAfter(resp.Header.Get("Retry-After"), ramp, cfg.RetryAfterCapRatio)
			rampDelay := computeRampDelay(ramp, rampIndex)
			minDelayMs := slices.Min(ramp.DelaysMs)
			delay := decideDelay(capped, rampDelay, minDelayMs, ramp.JitterRatio, cfg.SmallRetryAfterFixed)
			rampIndex++ // 无论是否使用 Retry-After 都递增

			logger.Info("req=%s attempt=%d sleep_ms=%d small_ra_fixed=%v capped_ms=%d ramp_ms=%d min_ms=%d before_attempt=%d",
				reqID, attempt, delay.Milliseconds(), cfg.SmallRetryAfterFixed,
				capped.Milliseconds(), rampDelay.Milliseconds(), minDelayMs, attempt+1)
			if !sleepWithContext(ctx, delay) {
				return nil, ctx.Err()
			}
			continue
		}

		// 链路层网关错误（502/503/504 + Cloudflare 52x）：按 max5xxRetries 重试（-1 = 无限），
		// 耗尽后拦截 HTML 包装为 OpenAI 兼容 JSON。判定见 isGatewayFailure。
		if isGatewayFailure(resp.StatusCode) {
			bodySnippet, truncated := readBodySnippet(resp, logger, reqID, attempt,
				time.Duration(cfg.ResponseBodyIdleTimeoutSec)*time.Second)

			retried, err := retryGatewayFailure(ctx, resp, &rampIndex, &hardRetries, cfg, logger, reqID, attempt)
			if err != nil {
				return nil, err
			}
			if retried {
				continue
			}
			return wrapGatewayFailure(resp, bodySnippet, truncated, logger, reqID), nil
		}

		// 3xx 原样返回状态码，但摘掉 Location / Content-Location：SDK 若自动跟随，
		// 会绕过网关的白名单/重试直达 Location 指向的主机（可能把 Authorization 带过去）。
		suppressRedirect(resp, logger, reqID, attempt)
		logger.Info("req=%s attempt=%d status=%d final=ok", reqID, attempt, resp.StatusCode)
		return resp, nil
	}
}

// suppressRedirect 保留 3xx 状态码与 body，但移除 Location / Content-Location，
// 防止下游 SDK 自动跟随重定向绕过网关。重试路径与透传路径共用。
func suppressRedirect(resp *http.Response, logger *Logger, reqID string, attempt int) {
	if resp.StatusCode < 300 || resp.StatusCode >= 400 {
		return
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		return
	}
	logger.Warn("req=%s attempt=%d status=%d redirect_suppressed", reqID, attempt, resp.StatusCode)
	resp.Header.Del("Location")
	resp.Header.Del("Content-Location")
}

// hardRetryExhausted 判断 5xx / 网络错误共用的重试预算是否用尽。
// Max5xxRetries < 0（即 -1）表示无限重试：只受客户端 ctx 取消约束。
func hardRetryExhausted(cfg *Config, used int) bool {
	return cfg.Max5xxRetries >= 0 && used >= cfg.Max5xxRetries
}

// retryBudgetLabel 把预算值渲染成日志分母：-1 显示 unlimited。
func retryBudgetLabel(n int) string {
	if n < 0 {
		return "unlimited"
	}
	return strconv.Itoa(n)
}

// retryGatewayFailure 决定网关错误是否继续重试：额度未用尽则按 normalRamp 退避
// （Retry-After 封顶后作下限，rampIndex 与 429 共享保持退避曲线连续），睡眠后返回 true；
// 额度耗尽记 final=5xx_intercept 并返回 false，由调用方走拦截包装。
// 额度与网络层错误共用（见 retryNetworkFailure）；-1 表示无限。
func retryGatewayFailure(ctx context.Context, resp *http.Response, rampIndex, hardRetries *int,
	cfg *Config, logger *Logger, reqID string, attempt int) (bool, error) {
	if hardRetryExhausted(cfg, *hardRetries) {
		logger.Info("req=%s attempt=%d status=%d retry_used=%d/%s final=5xx_intercept",
			reqID, attempt, resp.StatusCode, *hardRetries, retryBudgetLabel(cfg.Max5xxRetries))
		return false, nil
	}

	*hardRetries++
	ramp := &cfg.NormalRamp
	capped := capRetryAfter(resp.Header.Get("Retry-After"), ramp, cfg.RetryAfterCapRatio)
	rampDelay := computeRampDelay(ramp, *rampIndex)
	delay := max(capped, rampDelay) // Retry-After 是下限；max 为 Go 1.21+ 内建
	(*rampIndex)++                  // 与 429 共享，保持退避曲线连续

	logger.Warn("req=%s attempt=%d status=%d final=5xx_retry capped_ms=%d ramp_ms=%d sleep_ms=%d before_attempt=%d",
		reqID, attempt, resp.StatusCode, capped.Milliseconds(), rampDelay.Milliseconds(),
		delay.Milliseconds(), attempt+1)
	if !sleepWithContext(ctx, delay) {
		return false, ctx.Err()
	}
	return true, nil
}

// retryNetworkFailure 决定网络层错误是否继续重试：与 retryGatewayFailure 共用 hardRetries
// 预算与 rampIndex 退避曲线，保证总尝试次数有上限（Max5xxRetries = -1 时无上限，直到
// 客户端断开）。网络错误没有 Retry-After，退避完全由 normalRamp 决定；ctx 已取消
// （agent 断）返回 ctx.Err() 由调用方静默收手。
func retryNetworkFailure(ctx context.Context, cause error, rampIndex, hardRetries *int,
	cfg *Config, logger *Logger, reqID string, attempt int) (bool, error) {
	if hardRetryExhausted(cfg, *hardRetries) {
		logger.Warn("req=%s attempt=%d network_error=%v retry_used=%d/%s final=502",
			reqID, attempt, cause, *hardRetries, retryBudgetLabel(cfg.Max5xxRetries))
		return false, nil
	}

	*hardRetries++
	delay := computeRampDelay(&cfg.NormalRamp, *rampIndex)
	(*rampIndex)++ // 与 429 / 5xx 共享，保持退避曲线连续

	logger.Warn("req=%s attempt=%d network_error=%v retry_used=%d/%s sleep_ms=%d before_attempt=%d",
		reqID, attempt, cause, *hardRetries, retryBudgetLabel(cfg.Max5xxRetries),
		delay.Milliseconds(), attempt+1)
	if !sleepWithContext(ctx, delay) {
		return false, ctx.Err()
	}
	return true, nil
}

// wrapGatewayFailure 在 5xx 重试耗尽后生成最终响应：HTML 错误页会令 OpenAI 兼容 SDK
// 解析崩溃，包装为 JSON 并覆写 Content-Type、摘掉 Content-Encoding（新 body 是明文）；
// JSON / 纯文本以 64KB 截断副本透传。
func wrapGatewayFailure(resp *http.Response, bodySnippet []byte, truncated bool, logger *Logger, reqID string) *http.Response {
	lower := strings.ToLower(string(bodySnippet))
	if strings.Contains(lower, "<html") || strings.Contains(lower, "<!doctype html") {
		errorJSON := fmt.Sprintf(`{"error": {"message": "Upstream returned %d with an HTML error page; intercepted and wrapped by llm-retry-gateway.", "type": "upstream_error"}}`, resp.StatusCode)
		resp = buildSyntheticResponse(resp, []byte(errorJSON))
		resp.Header.Set("Content-Type", "application/json; charset=utf-8")
		resp.Header.Del("Content-Encoding") // 新 body 是明文 JSON，原压缩标注必须摘掉
		logger.Info("req=%s final=5xx_wrapped", reqID)
		return resp
	}
	if truncated { // 非 HTML 且命中截断上限：透传副本可能不完整
		logger.Warn("req=%s 5xx body truncated at %d bytes", reqID, max429BodyBytes)
	}
	return buildSyntheticResponse(resp, bodySnippet)
}

func buildSyntheticResponse(orig *http.Response, bodyBytes []byte) *http.Response {
	h := orig.Header.Clone()
	h.Del("Transfer-Encoding")
	h.Set("Content-Length", strconv.Itoa(len(bodyBytes)))
	// 不删 Content-Encoding / Content-Type / Retry-After（端到端头）。
	// 合成响应只出现在「网关已经判定重试无意义」时（配额耗尽 / 5xx 额度用尽），
	// 用 x-should-retry: false 告诉 SDK 别再重发——否则 openai / anthropic SDK 会按 429/5xx
	// 各自再重试 max_retries 次，把网关刚花完的等待时间再乘几倍。
	h.Set("X-Should-Retry", "false")
	return &http.Response{
		Status:        orig.Status,
		StatusCode:    orig.StatusCode,
		Proto:         orig.Proto,
		ProtoMajor:    orig.ProtoMajor,
		ProtoMinor:    orig.ProtoMinor,
		Header:        h,
		Body:          io.NopCloser(bytes.NewReader(bodyBytes)),
		ContentLength: int64(len(bodyBytes)),
		Request:       orig.Request,
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func rampFor(class Classification, cfg *Config) *RampConfig {
	if class == ClassAmbiguousQuota {
		return &cfg.AmbiguousRamp
	}
	return &cfg.NormalRamp
}

// ---------------------------------------------------------------------------
// 8. 分类器
// ---------------------------------------------------------------------------

func extractTextForMatching(bodyBytes []byte) string {
	var v map[string]any
	if err := json.Unmarshal(bodyBytes, &v); err != nil {
		return string(bodyBytes)
	}

	var parts []string
	addString := func(x any) {
		if s, ok := x.(string); ok {
			parts = append(parts, s)
		}
	}
	if e, ok := v["error"].(map[string]any); ok {
		addString(e["type"])
		addString(e["code"])
		addString(e["message"])
	} else {
		addString(v["error"]) // error 为字符串时也能参与匹配
	}
	addString(v["message"])
	addString(v["detail"])
	addString(v["code"])
	return strings.Join(parts, " ")
}

func classify(bodyBytes []byte, headers http.Header, cfg *Config) Classification {
	haystack := strings.ToLower(extractTextForMatching(bodyBytes))

	if matchesAny(haystack, cfg.QuotaExhaustedPatterns) {
		return ClassQuotaExhausted
	}
	if matchesAny(haystack, cfg.RateLimitPatterns) {
		return ClassRateLimit
	}
	if matchesAny(haystack, cfg.AmbiguousQuotaPatterns) {
		return ClassAmbiguousQuota
	}
	if parseRetryAfter(headers.Get("Retry-After")) > 0 {
		return ClassRateLimit
	}
	return ClassUnclassified
}

// matchesAny 大小写不敏感子串匹配任一 pattern（haystack 须已小写化）。
// pattern 为空时跳过：空串的 strings.Contains 恒为真，会把整类 429 误判成同一类。
func matchesAny(haystack string, patterns []string) bool {
	for _, p := range patterns {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if strings.Contains(haystack, p) {
			return true
		}
	}
	return false
}

// readLimited 最多读 limit 字节；多读 1 字节以区分「恰好 limit 长」与「被截断」（truncated）。
// 读错误时也先截断再返回，保证返回值永远不超过 limit。
func readLimited(body io.Reader, limit int) ([]byte, bool, error) {
	if limit < 0 {
		limit = 0
	}
	buf, err := io.ReadAll(io.LimitReader(body, int64(limit)+1))
	if len(buf) > limit {
		return buf[:limit], true, err
	}
	return buf, false, err
}

// ---------------------------------------------------------------------------
// 9. 退避计算
// ---------------------------------------------------------------------------

// decideDelay 计算重试前的等待时间。
// 当 fixed 为 true 且上游 Retry-After 解析结果 <= 所选 ramp 的 min(delaysMs) 时，
// 延迟固定为 min(delaysMs)×抖动，不再与 rampDelay 取 max（即跳过爬坡序列）；
// 其余情况保持 max(capped, rampDelay)。抽取为纯函数以便单测覆盖两条分支。
func decideDelay(capped, rampDelay time.Duration, minDelayMs int, jitterRatio float64, fixed bool) time.Duration {
	if fixed && capped > 0 && capped <= time.Duration(minDelayMs)*time.Millisecond {
		return jitterDuration(minDelayMs, jitterRatio)
	}
	return max(capped, rampDelay)
}

func computeRampDelay(ramp *RampConfig, index int) time.Duration {
	v := ramp.DelaysMs[index%len(ramp.DelaysMs)]
	return jitterDuration(v, ramp.JitterRatio)
}

// jitterDuration 返回 v×(1±ratio) 的随机时长。
// computeRampDelay 与 decideDelay 共用同一抖动公式，保证语义一致。
// v 先夹到 maxRampDelayMs：time.Duration(v) * time.Millisecond 在 v 过大时会溢出成负值，
// 负延迟会被 sleepWithContext 当成 0 等待（热循环）。启动校验已拒收超限值，这里是运行期兜底。
func jitterDuration(v int, ratio float64) time.Duration {
	if v <= 0 {
		return 0
	}
	if v > maxRampDelayMs {
		v = maxRampDelayMs
	}
	jitter := float64(v) * ratio
	actual := float64(v) - jitter + mrand.Float64()*2*jitter
	return time.Duration(actual) * time.Millisecond
}

func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if sec, err := strconv.ParseInt(v, 10, 64); err == nil && sec >= 0 {
		const maxDuration = time.Duration(1<<63 - 1)
		if sec > int64(maxDuration/time.Second) {
			return maxDuration
		}
		return time.Duration(sec) * time.Second
	} else if numErr, ok := err.(*strconv.NumError); ok && numErr.Err == strconv.ErrRange && !strings.HasPrefix(v, "-") {
		// 超出 int64 的正数秒数同样饱和，避免超大 Retry-After 被当成无效值。
		return time.Duration(1<<63 - 1)
	}
	if t, err := http.ParseTime(v); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return d
	}
	return 0
}

// capRetryAfter 解析 Retry-After 并封顶为 max(delaysMs) × capRatio；429 与 5xx 重试共用，
// 抽取以免同一段计算在两个分支各写一遍。
// 无有效值返回 0，调用方以 max(capped, rampDelay) 兜底为纯 ramp 延迟。
func capRetryAfter(retryAfter string, ramp *RampConfig, capRatio int) time.Duration {
	ra := parseRetryAfter(retryAfter)
	if ra <= 0 {
		return 0
	}
	capDelay := time.Duration(slices.Max(ramp.DelaysMs)) * time.Millisecond *
		time.Duration(capRatio)
	if capDelay <= 0 { // 极端 capRatio 使整型溢出为负时不封顶，保住 Retry-After 下限语义
		return ra
	}
	return min(ra, capDelay)
}

// ---------------------------------------------------------------------------
// 10. 流式透传 / Header / 错误响应
// ---------------------------------------------------------------------------

// idleTimeoutBody 在两次 Read 之间超过 timeout 没有数据时关闭底层 body：
// ResponseHeaderTimeout 只覆盖到响应头，上游发完头后挂起 body 会一直占着 handler；
// 这里用空闲计时器把死连接踢掉。timeout <= 0 时调用方不应包装（SSE 长空闲合法）。
type idleTimeoutBody struct {
	body    io.ReadCloser
	timeout time.Duration
	timer   *time.Timer
	mu      sync.Mutex
	closed  bool
}

func newIdleTimeoutBody(body io.ReadCloser, timeout time.Duration) io.ReadCloser {
	if timeout <= 0 {
		return body
	}
	b := &idleTimeoutBody{body: body, timeout: timeout}
	b.timer = time.AfterFunc(timeout, func() {
		b.mu.Lock()
		if !b.closed {
			b.closed = true
			_ = b.body.Close()
		}
		b.mu.Unlock()
	})
	return b
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	b.timer.Reset(b.timeout)
	b.mu.Unlock()
	return b.body.Read(p)
}

func (b *idleTimeoutBody) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.timer.Stop()
	b.mu.Unlock()
	return b.body.Close()
}

func streamResponse(ctx context.Context, w http.ResponseWriter, resp *http.Response, logger *Logger, reqID string) {
	delHopByHop(resp.Header)
	copyHeader(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				// 客户端断开时，Write 通常会立刻报错
				logger.Debug("req=%s stream write error (client gone?): %v", reqID, werr)
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			if err != io.EOF {
				if ctx.Err() != nil {
					// 客户端断开导致请求 context 取消：正常高频现象，降级为 Debug
					logger.Debug("req=%s stream closed by client", reqID)
				} else {
					// context 没取消但 Read 报错，说明是上游服务端异常中断，保留 Warn
					logger.Warn("req=%s stream copy error: %v", reqID, err)
				}
			}
			return
		}
	}
}

func copyHeader(dst, src http.Header) {
	for k, vs := range src {
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}

// prepareUpstreamHeader 复制客户端请求头并做代理基础清理：剥掉 Host / Content-Length /
// Expect（RFC 7231：代理不得转发 Expect，否则白等 1s ExpectContinueTimeout）与逐跳头，
// 透传与重试两条转发路径共用；重试路径在此之上另行删除 Accept-Encoding（见 forwardWithRetry）。
func prepareUpstreamHeader(dst, src http.Header) {
	copyHeader(dst, src)
	dst.Del("Host")
	dst.Del("Content-Length")
	dst.Del("Expect")
	delHopByHop(dst)
}

// delHopByHop 先展开 Connection / Proxy-Connection 的 token，再删固定 9 项。
// 必须用 Values 而非 Get：Get 只返回第一行，多个 Connection 行会漏删 token。
func delHopByHop(h http.Header) {
	for _, key := range []string{"Connection", "Proxy-Connection"} {
		for _, v := range h.Values(key) {
			for _, token := range strings.Split(v, ",") {
				if t := strings.TrimSpace(token); t != "" {
					h.Del(t)
				}
			}
		}
	}
	for _, k := range hopByHopHeaders {
		h.Del(k)
	}
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// ---------------------------------------------------------------------------
// 11. 工具
// ---------------------------------------------------------------------------

func newRequestID() string {
	b := make([]byte, 4)
	// 失败即系统熵源不可用，属灾难性环境问题；reqID 仅用于日志关联，忽略之。
	_, _ = crand.Read(b)
	return fmt.Sprintf("%x", b)
}

// ---------------------------------------------------------------------------
// 12. 本地控制台（/__control/）
// ---------------------------------------------------------------------------

// Control 承载 /__control/ 的运行时状态：请求计数、启动时间、优雅停止信号。
// 由 main() 创建后经 handle 传入，不引入包级变量。
type Control struct {
	enabled   bool
	startedAt time.Time
	cfgPath   string
	cfg       *Config
	logger    *Logger
	requests  atomic.Int64
	done      chan struct{}
	once      sync.Once
}

func newControl(cfg *Config, cfgPath string, logger *Logger) *Control {
	return &Control{
		enabled:   cfg.ControlEnabled,
		startedAt: time.Now(),
		cfgPath:   cfgPath,
		cfg:       cfg,
		logger:    logger,
		done:      make(chan struct{}),
	}
}

// isControlPath 只认 /__control 与 /__control/*，避免把 /__controlx 之类的上游路径误吞。
func isControlPath(p string) bool {
	return p == "/__control" || strings.HasPrefix(p, "/__control/")
}

// serve 分发控制端点。页面本身不需要 X-Control（浏览器地址栏导航带不了自定义头，
// 且页面无副作用）；所有有副作用的 API 都要求 X-Control: 1 —— 跨站请求带自定义头
// 会先触发预检，而网关不回 CORS 头，浏览器因此发不出真实请求（CSRF 防护）。
func (c *Control) serve(w http.ResponseWriter, r *http.Request) {
	if !c.enabled {
		writeJSONError(w, http.StatusNotFound, "control endpoints disabled; set controlEnabled: true")
		return
	}
	switch strings.TrimSuffix(r.URL.Path, "/") {
	case "/__control":
		if !requireMethod(w, r, http.MethodGet) {
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// 防 clickjacking：X-Control 挡跨站 fetch，但挡不住 iframe 内的真实点击。
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
		_, _ = io.WriteString(w, controlPageHTML)
	case "/__control/status":
		if !c.requireControl(w, r, http.MethodGet) {
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(struct {
			Version       string `json:"version"`
			PID           int    `json:"pid"`
			UptimeSeconds int64  `json:"uptimeSeconds"`
			Listen        string `json:"listen"`
			ConfigPath    string `json:"configPath"`
			LogLevel      string `json:"logLevel"`
			Requests      int64  `json:"requests"`
		}{
			Version:       version,
			PID:           os.Getpid(),
			UptimeSeconds: int64(time.Since(c.startedAt).Seconds()),
			Listen:        c.cfg.Listen,
			ConfigPath:    c.cfgPath,
			LogLevel:      c.cfg.LogLevel,
			Requests:      c.requests.Load(),
		})
	case "/__control/logs":
		if !c.requireControl(w, r, http.MethodGet) {
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(struct {
			Lines []string `json:"lines"`
		}{Lines: c.logger.tail(parseTail(r.URL.Query().Get("tail")))})
	case "/__control/shutdown":
		if !c.requireControl(w, r, http.MethodPost) {
			return
		}
		// 先把响应写完，再通知 main 关停：srv.Shutdown 会等本 handler 返回。
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "{\"status\":\"shutting down\"}\n")
		c.once.Do(func() { close(c.done) })
	default:
		writeJSONError(w, http.StatusNotFound, "unknown control endpoint")
	}
}

// requireControl 校验 CSRF 头与方法；返回 false 表示已写好错误响应。
// 先查头再查方法：跨站简单请求（表单 / img）不带自定义头，一律 403。
func (c *Control) requireControl(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Header.Get("X-Control") != "1" {
		writeJSONError(w, http.StatusForbidden, "missing X-Control: 1 header")
		return false
	}
	return requireMethod(w, r, method)
}

// requireMethod 校验请求方法；不匹配时写 405 + Allow 并返回 false。
func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
	return false
}

// parseTail 解析 ?tail=N：缺省/非法/非正数或超过上限时回退到 logRingSize。
func parseTail(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > logRingSize {
		return logRingSize
	}
	return n
}

const controlPageHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light">
<title>llm-retry-gateway</title>
<style>
  :root{
    --bg:#f4f6fa; --card:#fff; --line:#e3e8f0; --text:#1f2937; --muted:#6b7280;
    --danger:#dc2626; --danger-dark:#b91c1c;
  }
  *{box-sizing:border-box}
  body{margin:0;padding:32px 20px 48px;background:var(--bg);color:var(--text);
       font:15px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI","Microsoft YaHei",sans-serif}
  .wrap{max-width:920px;margin:0 auto}
  header{display:flex;align-items:center;justify-content:space-between;gap:16px;margin-bottom:20px}
  h1{font-size:22px;font-weight:650;margin:0;letter-spacing:.2px}
  h1 .ver{font-size:12px;font-weight:600;color:var(--muted);margin-left:8px;letter-spacing:.3px}
  .pill{display:inline-flex;align-items:center;gap:8px;padding:6px 14px;border-radius:999px;
        background:#ecfdf3;color:#166534;font-size:13px;font-weight:600;border:1px solid #bbf7d0}
  .dot{width:8px;height:8px;border-radius:50%;background:#16a34a;box-shadow:0 0 0 3px rgba(22,163,74,.15)}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:14px;margin-bottom:16px}
  .card{background:var(--card);border:1px solid var(--line);border-radius:14px;
        box-shadow:0 1px 2px rgba(16,24,40,.04),0 8px 24px -18px rgba(16,24,40,.25)}
  .stat{padding:16px 18px}
  .stat .label{font-size:12px;color:var(--muted);letter-spacing:.4px;text-transform:uppercase}
  .stat .value{margin-top:6px;font-size:20px;font-weight:650;font-variant-numeric:tabular-nums;word-break:break-all}
  .panel{padding:18px}
  .panel-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:10px}
  .panel-head h2{font-size:14px;font-weight:650;margin:0;color:var(--muted)}
  .actions{display:flex;align-items:center;gap:12px}
  button{appearance:none;border:0;border-radius:10px;padding:10px 18px;font-size:14px;font-weight:600;
         color:#fff;background:var(--danger);cursor:pointer;transition:background .15s,transform .05s}
  button:hover{background:var(--danger-dark)}
  button:active{transform:translateY(1px)}
  button:disabled{opacity:.55;cursor:default}
  #msg{font-size:13px;color:var(--muted)}
  pre{margin:0;padding:14px 16px;background:#fbfcfe;border:1px solid var(--line);border-radius:10px;
      height:46vh;min-height:220px;overflow:auto;font:13px/1.65 ui-monospace,SFMono-Regular,Consolas,monospace;
      white-space:pre-wrap;word-break:break-all;color:#334155}
  footer{margin-top:18px;font-size:12px;color:var(--muted);text-align:center}
  @media (max-width:560px){body{padding:20px 12px} header{flex-direction:column;align-items:flex-start}}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>llm-retry-gateway<span class="ver" id="ver"></span></h1>
    <span class="pill"><span class="dot" id="dot"></span><span id="state">连接中…</span></span>
  </header>

  <div class="grid">
    <div class="card stat"><div class="label">运行时长</div><div class="value" id="uptime">-</div></div>
    <div class="card stat"><div class="label">请求数</div><div class="value" id="requests">-</div></div>
    <div class="card stat"><div class="label">监听地址</div><div class="value" id="listen">-</div></div>
    <div class="card stat"><div class="label">PID</div><div class="value" id="pid">-</div></div>
  </div>

  <div class="card panel">
    <div class="panel-head">
      <h2>最近日志（每 2 秒刷新，最多 100 行）</h2>
      <div class="actions">
        <span id="msg"></span>
        <button id="stop">停止网关</button>
      </div>
    </div>
    <pre id="logs"></pre>
  </div>

  <footer>仅监听 127.0.0.1 · 停止走 srv.Shutdown，最多等 5 秒让在途请求收尾</footer>
</div>
<script>
var H = {'X-Control': '1'};
function fmt(n){var h=Math.floor(n/3600),m=Math.floor(n%3600/60),s=n%60;return h+'h '+m+'m '+s+'s';}
function setState(ok){
  document.getElementById('state').textContent=ok?'运行中':'已停止或无法连接';
  var dot=document.getElementById('dot');
  dot.style.background=ok?'#16a34a':'#9ca3af';
  dot.style.boxShadow=ok?'0 0 0 3px rgba(22,163,74,.15)':'0 0 0 3px rgba(156,163,175,.18)';
}
function refresh(){
  fetch('/__control/status',{headers:H,cache:'no-store'}).then(function(r){if(!r.ok){throw new Error('status '+r.status);}return r.json()}).then(function(d){
    setState(true);
    document.getElementById('uptime').textContent=fmt(d.uptimeSeconds);
    document.getElementById('listen').textContent=d.listen;
    document.getElementById('requests').textContent=d.requests;
    document.getElementById('pid').textContent=d.pid;
    document.getElementById('ver').textContent=d.version?'v'+d.version:'';
  }).catch(function(){setState(false);});
  fetch('/__control/logs?tail=100',{headers:H,cache:'no-store'}).then(function(r){if(!r.ok){throw new Error('logs '+r.status);}return r.json()}).then(function(d){
    var pre=document.getElementById('logs');
    var stick=pre.scrollTop+pre.clientHeight>=pre.scrollHeight-24;
    pre.textContent=(d.lines||[]).join('\n');
    if(stick){pre.scrollTop=pre.scrollHeight;}
  }).catch(function(){});
}
document.getElementById('stop').addEventListener('click',function(){
  if(!confirm('确定停止网关？在途请求会被中断。')){return;}
  var b=this;b.disabled=true;
  fetch('/__control/shutdown',{method:'POST',headers:H}).then(function(r){if(!r.ok){throw new Error('shutdown '+r.status);}document.getElementById('msg').textContent='已发送停止指令';setTimeout(refresh,500);}).catch(function(){
    document.getElementById('msg').textContent='停止失败，请用 stop.bat';
    b.disabled=false;
  });
});
refresh();
setInterval(refresh,2000);
</script>
</body>
</html>
`
