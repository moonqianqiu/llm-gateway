package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// failingResponseWriter 模拟客户端在流式响应中途断开：Write 立即失败。
type failingResponseWriter struct{ header http.Header }

func (w *failingResponseWriter) Header() http.Header        { return w.header }
func (w *failingResponseWriter) Write([]byte) (int, error)  { return 0, errors.New("client gone") }
func (w *failingResponseWriter) WriteHeader(statusCode int) {}

// ---------------------------------------------------------------------------
// 测试辅助
// ---------------------------------------------------------------------------

func testLogger() *Logger { return &Logger{level: LevelError} }

// tinyRamp 让端到端测试不必真的等几秒。
func testConfig() *Config {
	cfg := defaultConfig()
	cfg.AllowHttp = true
	cfg.MaxBodyBytes = 1 << 20
	cfg.NormalRamp = RampConfig{DelaysMs: []int{1, 1, 1}, JitterRatio: 0}
	cfg.AmbiguousRamp = RampConfig{DelaysMs: []int{2, 2, 2}, JitterRatio: 0}
	return cfg
}

// startGateway 测试专用 10s 超时（流式 / 非流式同值），与生产配置解耦。
func startGateway(t *testing.T, cfg *Config) *httptest.Server {
	t.Helper()
	return startGatewayWith(t, cfg, newUpstreamClients(10*time.Second, 10*time.Second))
}

// startGatewayWith 自定义上游 client，用于验证流式 / 非流式的超时选择。
func startGatewayWith(t *testing.T, cfg *Config, clients *upstreamClients) *httptest.Server {
	t.Helper()
	return startGatewayWithControl(t, cfg, clients, testControl(false))
}

// testControl 构造一个控制端点实例；enabled=false 时行为与未引入控制台前一致（404）。
func testControl(enabled bool) *Control {
	return &Control{
		enabled:   enabled,
		startedAt: time.Now(),
		cfgPath:   "config.json",
		logger:    testLogger(),
		done:      make(chan struct{}),
	}
}

// startGatewayWithControl 允许测试直接观察 Control 的 done / requests。
func startGatewayWithControl(t *testing.T, cfg *Config, clients *upstreamClients, ctl *Control) *httptest.Server {
	t.Helper()
	ctl.cfg = cfg
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, cfg, ctl.logger, clients, ctl)
	}))
}

// startControlGateway 用固定的短超时 client 启动带控制端点的网关，省去各用例重复填写 clients。
func startControlGateway(t *testing.T, cfg *Config, ctl *Control) *httptest.Server {
	t.Helper()
	return startGatewayWithControl(t, cfg, newUpstreamClients(time.Second, time.Second), ctl)
}

// gatewayTarget 拼出带 // 前缀的目标 URL，同时验证 Go 客户端不会归一化 //。
func gatewayTarget(gw, upstream *httptest.Server, path string) string {
	return gw.URL + "/http://" + strings.TrimPrefix(upstream.URL, "http://") + path
}

// ---------------------------------------------------------------------------
// extractUpstreamURL / normalizeHost
// ---------------------------------------------------------------------------

func TestNormalizeHost(t *testing.T) {
	cases := map[string]string{
		"api.example.com:443": "api.example.com",
		"api.example.com":     "api.example.com",
		"[::1]:443":           "::1",
		"[::1]":               "::1",
		"::1":                 "::1",
		"127.0.0.1:18888":     "127.0.0.1",
		"localhost":           "localhost",
		"localhost:18888":     "localhost",
		"API.Example.COM.":    "api.example.com",
		" api.example.com ":   "api.example.com",
	}
	for in, want := range cases {
		if got := normalizeHost(in); got != want {
			t.Errorf("normalizeHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestValidBareHostname(t *testing.T) {
	valid := []string{
		"api.example.com", "API.Example.com.", "localhost", "127.0.0.1",
		"api.example.com:443", "[::1]", "[::1]:443", "::1", " host.local ", "例子.测试",
	}
	for _, h := range valid {
		if !validBareHostname(h) {
			t.Errorf("validBareHostname(%q) = false", h)
		}
	}
	invalid := []string{
		"", "https://api.example.com", "api.example.com/v1", "user:pass@api.example.com",
		"api.example.com?x=1", "api.example.com#frag", "api.example.com,evil.com",
		"api..example.com", "-api.example.com", "api-.example.com", "api.example.com:",
		"api.example.com:bad", "api.example.com:65536", "[::1", "[not-ip]",
	}
	for _, h := range invalid {
		if validBareHostname(h) {
			t.Errorf("validBareHostname(%q) = true", h)
		}
	}
}

func reqWithURI(target string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{"model":"x"}`))
	// 显式保留原始 RequestURI（含 //）
	r.RequestURI = target
	return r
}

func TestExtractUpstreamURL(t *testing.T) {
	cfg := testConfig()

	u, err := extractUpstreamURL(reqWithURI("/https://api.openai.com/v1/chat/completions?foo=1"), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if u.Scheme != "https" || u.Hostname() != "api.openai.com" || u.Path != "/v1/chat/completions" {
		t.Fatalf("bad parse: scheme=%q host=%q path=%q", u.Scheme, u.Hostname(), u.Path)
	}
	if u.RawQuery != "foo=1" {
		t.Fatalf("query lost: %q", u.RawQuery)
	}

	// http:// 上游：allowHttp=false 时拒绝，错误消息含配置项名
	cfgNoHTTP := testConfig()
	cfgNoHTTP.AllowHttp = false
	_, err = extractUpstreamURL(reqWithURI("/http://host/v1/chat/completions"), cfgNoHTTP)
	if err != errHTTPNotAllowed {
		t.Fatalf("want errHTTPNotAllowed, got %v", err)
	}
	if !strings.Contains(err.Error(), "allowHttp: true") {
		t.Fatalf("http-upstream error must name the config option: %q", err.Error())
	}

	// allowHttp=true 时放行
	if _, err := extractUpstreamURL(reqWithURI("/http://host/v1/chat/completions"), cfg); err != nil {
		t.Fatalf("allowHttp=true should permit http upstream: %v", err)
	}

	// 缺前缀 / 非法 scheme
	for _, target := range []string{"/v1/models", "/ftp://example.com/"} {
		if _, err := extractUpstreamURL(reqWithURI(target), cfg); err == nil {
			t.Errorf("expected error for %q", target)
		}
	}
}

func TestExtractUpstreamURL_HTTP2Fallback(t *testing.T) {
	// RequestURI 为空时走 EscapedPath 回退（防御性分支）
	r := httptest.NewRequest(http.MethodPost, "/https://api.openai.com/v1/chat/completions", nil)
	r.RequestURI = ""
	u, err := extractUpstreamURL(r, testConfig())
	if err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	if u.Hostname() != "api.openai.com" {
		t.Fatalf("bad host: %q", u.Hostname())
	}
}

func TestIsRetryPath(t *testing.T) {
	for _, p := range []string{
		"/v1/chat/completions", "/chat/completions", "/v1/responses", "/v1/messages",
		"/v1/chat/completions/", "/api/v1/responses/",
		"/v1beta/models/gemini-2.5-pro:generateContent",
		"/v1beta/models/gemini-2.5-pro:streamGenerateContent",
		"/v1beta/models/gemini-2.5-pro:generateContent/",
	} {
		if !isRetryPath(p) {
			t.Errorf("isRetryPath(%q) = false, want true", p)
		}
	}
	for _, p := range []string{
		"/v1/models", "/v1/embeddings", "/v1/completions", "/v1/messages/count_tokens", "/responses/resp_123", "/", "",
		"/v1beta/models/gemini-2.5-pro", "/v1beta/models/gemini-2.5-pro:countTokens",
		"/v1beta/models/text-embedding-004:embedContent", "/v1beta/models/g:batchGenerateContent",
		"/v1beta/models/g:generateContentExtra",
	} {
		if isRetryPath(p) {
			t.Errorf("isRetryPath(%q) = true, want false", p)
		}
	}
}

func TestIsStreamRequest(t *testing.T) {
	yes := []string{`{"stream":true}`, `{"model":"x","stream":true}`, `{"model":"x", "stream": true}`}
	no := []string{`{}`, `{"stream":false}`, `not json`, ``}
	for _, b := range yes {
		if !isStreamRequest([]byte(b)) {
			t.Errorf("isStreamRequest(%s) = false, want true", b)
		}
	}
	for _, b := range no {
		if isStreamRequest([]byte(b)) {
			t.Errorf("isStreamRequest(%s) = true, want false", b)
		}
	}
}

func TestWantsStream(t *testing.T) {
	mustURL := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		return u
	}
	yes := []struct{ body, raw string }{
		{`{"stream":true}`, "https://api.openai.com/v1/chat/completions"},
		{`{"contents":[]}`, "https://generativelanguage.googleapis.com/v1beta/models/g:streamGenerateContent?alt=sse"},
		{`{}`, "https://generativelanguage.googleapis.com/v1beta/models/g:streamGenerateContent?alt=SSE"},
	}
	for _, c := range yes {
		if !wantsStream([]byte(c.body), mustURL(c.raw)) {
			t.Errorf("wantsStream(%s, %s) = false, want true", c.body, c.raw)
		}
	}
	no := []struct{ body, raw string }{
		{`{"stream":false}`, "https://api.openai.com/v1/chat/completions"},
		{`{"contents":[]}`, "https://generativelanguage.googleapis.com/v1beta/models/g:generateContent"},
		{`{"contents":[]}`, "https://generativelanguage.googleapis.com/v1beta/models/g:streamGenerateContent"},
		{`{}`, "https://generativelanguage.googleapis.com/v1beta/models/g:streamGenerateContent?alt=media"},
	}
	for _, c := range no {
		if wantsStream([]byte(c.body), mustURL(c.raw)) {
			t.Errorf("wantsStream(%s, %s) = true, want false", c.body, c.raw)
		}
	}
}

func TestExtractUpstreamURL_WhitelistNormalize(t *testing.T) {
	cfg := testConfig()
	cfg.AllowedUpstreamHosts = []string{"API.Example.com:443", "[::1]"}

	for _, target := range []string{
		"/https://api.example.com/v1/models",
		"/https://api.example.com:8443/v1/models",
		"/https://[::1]:443/v1/models",
	} {
		if _, err := extractUpstreamURL(reqWithURI(target), cfg); err != nil {
			t.Errorf("whitelist should allow %q: %v", target, err)
		}
	}
	if _, err := extractUpstreamURL(reqWithURI("/https://evil.example.com/v1/models"), cfg); err == nil {
		t.Error("host outside whitelist should be rejected")
	} else if ge, ok := err.(*gatewayError); !ok || ge.code != http.StatusForbidden {
		t.Errorf("want 403 gatewayError, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// 分类器
// ---------------------------------------------------------------------------

func TestClassify(t *testing.T) {
	cfg := testConfig()
	cases := []struct {
		name       string
		body       string
		retryAfter string
		want       Classification
	}{
		{"quota pattern wins over Retry-After", `{"error":{"type":"insufficient_quota","code":"credit_balance_exhausted"}}`, "30", ClassQuotaExhausted},
		{"quota pattern case-insensitive", `{"error":{"message":"DAILY USAGE LIMIT EXCEEDED"}}`, "", ClassQuotaExhausted},
		{"rate limit pattern", `{"error":{"type":"rate_limit_exceeded"}}`, "", ClassRateLimit},
		{"insufficient_quota beats Retry-After (E)", `{"error":{"type":"insufficient_quota","message":"quota issue"}}`, "1", ClassAmbiguousQuota},
		{"Retry-After as timing signal", `{"error":{"message":"slow down"}}`, "5", ClassRateLimit},
		{"bare 429 must not match", `{"message":"429"}`, "", ClassUnclassified},
		{"unclassified", `{"error":{"message":"unknown"}}`, "", ClassUnclassified},
		{"JSON parse failure falls back to raw body", `credit_balance_exhausted`, "", ClassQuotaExhausted},
		{"error as plain string", `{"error":"rate_limit_exceeded"}`, "", ClassRateLimit},
		{"Retry-After: 0 is not a valid signal", `{"error":{"message":"x"}}`, "0", ClassUnclassified},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := http.Header{}
			if c.retryAfter != "" {
				h.Set("Retry-After", c.retryAfter)
			}
			if got := classify([]byte(c.body), h, cfg); got != c.want {
				t.Errorf("classify = %v, want %v", got, c.want)
			}
		})
	}
}

func TestClassifyEmptyPatternDoesNotMatchAll(t *testing.T) {
	// 防御性回归：即使调用方绕过 validateConfig 传了空 pattern，也不能把所有 429
	// 判成同一类（空串的 strings.Contains 恒为真）。
	cfg := testConfig()
	cfg.QuotaExhaustedPatterns = []string{""}
	cfg.RateLimitPatterns = []string{"   "}
	cfg.AmbiguousQuotaPatterns = nil
	if got := classify([]byte(`{"error":{"message":"unknown"}}`), http.Header{}, cfg); got != ClassUnclassified {
		t.Errorf("classify with empty patterns = %v, want unclassified", got)
	}
}

func TestComputeRampDelay(t *testing.T) {
	ramp := &RampConfig{DelaysMs: []int{2000, 3000}, JitterRatio: 0}
	for i := 0; i < 6; i++ {
		want := time.Duration(ramp.DelaysMs[i%2]) * time.Millisecond
		if got := computeRampDelay(ramp, i); got != want {
			t.Errorf("index %d: got %v, want %v", i, got, want)
		}
	}

	jRamp := &RampConfig{DelaysMs: []int{1000}, JitterRatio: 0.25}
	for i := 0; i < 200; i++ {
		d := computeRampDelay(jRamp, i)
		if d < 750*time.Millisecond || d > 1250*time.Millisecond {
			t.Fatalf("jitter out of range: %v", d)
		}
	}
}

// TestJitterDurationClampsOverflow：delaysMs 越过上限时 time.Duration 乘法会溢出成负值，
// 负延迟被 sleepWithContext 当成 0 → 重试变热循环。jitterDuration 必须夹取而不是返回负值。
func TestJitterDurationClampsOverflow(t *testing.T) {
	for _, ratio := range []float64{0, 0.25, 1} {
		d := jitterDuration(10_000_000_000_000, ratio) // 1e13ms，溢出区间
		if d <= 0 {
			t.Fatalf("ratio=%v: jitterDuration returned %v, must stay positive", ratio, d)
		}
		upper := time.Duration(float64(maxRampDelayMs)*(1+ratio)) * time.Millisecond
		if d > upper {
			t.Fatalf("ratio=%v: jitterDuration = %v, want clamped to <= %v", ratio, d, upper)
		}
	}
	if d := jitterDuration(0, 0.25); d != 0 {
		t.Errorf("jitterDuration(0) = %v, want 0", d)
	}
	if d := jitterDuration(-5, 0.25); d != 0 {
		t.Errorf("jitterDuration(-5) = %v, want 0", d)
	}
}

func TestDecideDelay(t *testing.T) {
	// normalRamp: min=2000, jitter=0.25 → fixed 分支范围 [1500,2500]
	const minMs = 2000
	const ratio = 0.25
	rampDelay := 2500 * time.Millisecond

	cases := []struct {
		name      string
		capped    time.Duration
		rampDelay time.Duration
		fixed     bool
		wantExact time.Duration // 0 表示走范围断言
		wantRange [2]time.Duration
	}{
		{"fixed=false capped=1s", 1 * time.Second, rampDelay, false, rampDelay, [2]time.Duration{}},
		{"fixed=true capped=1s", 1 * time.Second, rampDelay, true, 0, [2]time.Duration{1500 * time.Millisecond, 2500 * time.Millisecond}},
		{"fixed=true capped==min(2s)", 2 * time.Second, rampDelay, true, 0, [2]time.Duration{1500 * time.Millisecond, 2500 * time.Millisecond}}, // ≤ 改动：2s == min 也触发
		{"fixed=true capped=0", 0, rampDelay, true, rampDelay, [2]time.Duration{}},
		{"fixed=true capped=3s", 3 * time.Second, rampDelay, true, 3 * time.Second, [2]time.Duration{}}, // 3s > min，不触发
		{"fixed=true capped=5s", 5 * time.Second, rampDelay, true, 5 * time.Second, [2]time.Duration{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantRange == [2]time.Duration{} {
				if got := decideDelay(tc.capped, tc.rampDelay, minMs, ratio, tc.fixed); got != tc.wantExact {
					t.Fatalf("got %v, want %v", got, tc.wantExact)
				}
				return
			}
			for i := 0; i < 100; i++ {
				got := decideDelay(tc.capped, tc.rampDelay, minMs, ratio, tc.fixed)
				if got < tc.wantRange[0] || got > tc.wantRange[1] {
					t.Fatalf("iter %d: got %v, want in [%v,%v]", i, got, tc.wantRange[0], tc.wantRange[1])
				}
			}
		})
	}
}

func TestParseRetryAfter(t *testing.T) {
	if got := parseRetryAfter("7"); got != 7*time.Second {
		t.Errorf("seconds: got %v", got)
	}
	if got := parseRetryAfter(""); got != 0 {
		t.Errorf("empty: got %v", got)
	}
	if got := parseRetryAfter("not-a-date"); got != 0 {
		t.Errorf("garbage: got %v", got)
	}
	if got := parseRetryAfter("9223372037"); got != time.Duration(1<<63-1) {
		t.Errorf("overflowing seconds must saturate, got %v", got)
	}
	if got := parseRetryAfter("999999999999999999999999"); got != time.Duration(1<<63-1) {
		t.Errorf("out-of-range seconds must saturate, got %v", got)
	}
	future := time.Now().Add(90 * time.Minute).UTC().Format(http.TimeFormat)
	if got := parseRetryAfter(future); got <= 0 || got > 91*time.Minute {
		t.Errorf("http-date: got %v", got)
	}
	past := time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)
	if got := parseRetryAfter(past); got != 0 {
		t.Errorf("past date should clamp to 0, got %v", got)
	}
}

func TestCapRetryAfter(t *testing.T) {
	ramp := &RampConfig{DelaysMs: []int{2000, 10000}, JitterRatio: 0}
	if got := capRetryAfter("", ramp, 4); got != 0 {
		t.Errorf("empty: got %v", got)
	}
	if got := capRetryAfter("7", ramp, 4); got != 7*time.Second {
		t.Errorf("uncapped: got %v", got)
	}
	// max(delaysMs)=10000ms × capRatio 4 = 40s 封顶
	if got := capRetryAfter("90", ramp, 4); got != 40*time.Second {
		t.Errorf("capped: got %v", got)
	}
	if got := capRetryAfter("9223372037", ramp, 4); got != 40*time.Second {
		t.Errorf("overflowing Retry-After must still be capped, got %v", got)
	}
	// 极端 capRatio 使 capDelay 整型溢出为负 → 不封顶，保住 Retry-After 下限语义
	if got := capRetryAfter("90", ramp, math.MaxInt64); got != 90*time.Second {
		t.Errorf("overflow guard: got %v", got)
	}
}

func TestSleepWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepWithContext(ctx, time.Hour) {
		t.Error("canceled context should return false immediately")
	}
	if !sleepWithContext(context.Background(), 0) {
		t.Error("zero duration should return true")
	}
}

// ---------------------------------------------------------------------------
// Header / 错误响应 / 工具
// ---------------------------------------------------------------------------

func TestDelHopByHop(t *testing.T) {
	h := http.Header{}
	h.Add("Connection", "X-Custom-A, keep-alive")
	h.Add("Connection", "X-Custom-B")
	h.Add("Proxy-Connection", "X-Proxy-Tok")
	h.Set("Trailer", "X-Foo")
	h.Set("Transfer-Encoding", "chunked")
	h.Set("Authorization", "Bearer sk-test")
	h.Set("Content-Encoding", "gzip")
	h.Set("Content-Type", "application/json")

	delHopByHop(h)

	for _, key := range []string{"Connection", "Keep-Alive", "Trailer", "Transfer-Encoding", "Proxy-Connection", "X-Custom-A", "X-Custom-B", "X-Proxy-Tok"} {
		if h.Get(key) != "" {
			t.Errorf("hop-by-hop header %q survived", key)
		}
	}
	for _, key := range []string{"Authorization", "Content-Encoding", "Content-Type"} {
		if h.Get(key) == "" {
			t.Errorf("end-to-end header %q was wrongly deleted", key)
		}
	}
}

func TestBuildSyntheticResponse(t *testing.T) {
	orig := &http.Response{
		Status:     "429 Too Many Requests",
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{},
	}
	orig.Header.Set("Content-Length", "100000") // 上游声明的大值，必须被覆盖
	orig.Header.Set("Transfer-Encoding", "chunked")
	orig.Header.Set("Content-Encoding", "gzip")
	orig.Header.Set("Retry-After", "30")
	orig.Header.Set("X-Should-Retry", "true") // 上游让 SDK 重试；合成响应表示「网关已判定重试无意义」，必须覆写为 false

	body := []byte(`{"error":{"code":"credit_balance_exhausted"}}`)
	resp := buildSyntheticResponse(orig, body)

	if got := resp.Header.Get("X-Should-Retry"); got != "false" {
		t.Errorf("X-Should-Retry = %q, want false", got)
	}
	if got, want := resp.Header.Get("Content-Length"), strconv.Itoa(len(body)); got != want {
		t.Errorf("Content-Length = %q, want %q", got, want)
	}
	if resp.Header.Get("Transfer-Encoding") != "" {
		t.Error("Transfer-Encoding should be removed")
	}
	for _, key := range []string{"Content-Encoding", "Retry-After"} {
		if resp.Header.Get(key) == "" {
			t.Errorf("end-to-end header %q must be preserved", key)
		}
	}
	got, _ := io.ReadAll(resp.Body)
	if string(got) != string(body) {
		t.Errorf("body mismatch: %q", got)
	}
}

func TestWriteJSONError(t *testing.T) {
	w := httptest.NewRecorder()
	writeJSONError(w, http.StatusForbidden, "upstream host not allowed: evil")
	if w.Code != http.StatusForbidden {
		t.Errorf("status = %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	var m map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if m["error"] == "" {
		t.Error("missing error field")
	}
}

func TestCopyHeaderAndNewRequestID(t *testing.T) {
	src := http.Header{}
	src.Add("X-Multi", "a")
	src.Add("X-Multi", "b")
	dst := http.Header{}
	copyHeader(dst, src)
	if len(dst.Values("X-Multi")) != 2 {
		t.Error("copyHeader lost multi-value header")
	}
	if id := newRequestID(); len(id) != 8 {
		t.Errorf("request ID length = %d, want 8", len(id))
	}
}

func TestReadLimitedTruncates(t *testing.T) {
	big := strings.Repeat("x", 200<<10)
	got, truncated, err := readLimited(strings.NewReader(big), max429BodyBytes)
	if err != nil {
		t.Fatalf("readLimited: %v", err)
	}
	if len(got) != max429BodyBytes {
		t.Errorf("len = %d, want %d", len(got), max429BodyBytes)
	}
	if !truncated {
		t.Error("over-limit body must report truncated=true")
	}
	// 恰好等于上限的 body 不算截断（否则日志会误报）
	exact := strings.Repeat("x", max429BodyBytes)
	got, truncated, err = readLimited(strings.NewReader(exact), max429BodyBytes)
	if err != nil || len(got) != max429BodyBytes || truncated {
		t.Errorf("exact-size body: len=%d truncated=%v err=%v", len(got), truncated, err)
	}
}

func TestReadLimitedErrorAfterLimitDoesNotOverflow(t *testing.T) {
	// 读错误发生在「多读的第 1 字节」时，旧实现会直接返回 limit+1 字节。
	body := readerFunc(func(p []byte) (int, error) {
		return copy(p, "abcde"), errors.New("boom")
	})
	got, truncated, err := readLimited(body, 4)
	if err == nil {
		t.Fatal("expected read error")
	}
	if len(got) != 4 || !truncated {
		t.Fatalf("len=%d truncated=%v, want 4/true", len(got), truncated)
	}
}

func TestLoggerWriterRoutesHTTPErrorLog(t *testing.T) {
	logger := &Logger{level: LevelError, out: log.New(io.Discard, "", 0)}
	w := loggerWriter{logger: logger}
	p := []byte("http: panic serving 127.0.0.1:1234: boom\n")
	n, err := w.Write(p)
	if err != nil || n != len(p) {
		t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, len(p))
	}
	if logs := strings.Join(logger.tail(10), "\n"); !strings.Contains(logs, "[ERROR] http: panic serving") {
		t.Fatalf("missing routed error log, got:\n%s", logs)
	}
}

func TestStreamResponseReadErrorLogsWarn(t *testing.T) {
	logger := &Logger{level: LevelDebug, out: log.New(io.Discard, "", 0)}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body: io.NopCloser(readerFunc(func([]byte) (int, error) {
			return 0, errors.New("upstream read failed")
		})),
	}
	rec := httptest.NewRecorder()
	streamResponse(context.Background(), rec, resp, logger, "test")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if logs := strings.Join(logger.tail(10), "\n"); !strings.Contains(logs, "stream copy error") {
		t.Fatalf("missing stream copy error log, got:\n%s", logs)
	}
}

func TestStreamResponseClientCanceledLogsDebug(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 模拟客户端已断开

	logger := &Logger{level: LevelDebug, out: log.New(io.Discard, "", 0)}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body: io.NopCloser(readerFunc(func([]byte) (int, error) {
			return 0, io.ErrUnexpectedEOF
		})),
	}
	rec := httptest.NewRecorder()
	streamResponse(ctx, rec, resp, logger, "test")

	if logs := strings.Join(logger.tail(10), "\n"); !strings.Contains(logs, "stream closed by client") {
		t.Fatalf("missing client-canceled log, got:\n%s", logs)
	}
}

func TestStreamResponseWriteErrorStops(t *testing.T) {
	logger := &Logger{level: LevelDebug, out: log.New(io.Discard, "", 0)}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("hello")),
	}
	w := &failingResponseWriter{header: make(http.Header)}
	streamResponse(context.Background(), w, resp, logger, "test")

	if logs := strings.Join(logger.tail(10), "\n"); !strings.Contains(logs, "stream write error") {
		t.Fatalf("missing write error log, got:\n%s", logs)
	}
}

func TestReadBodySnippetIdleTimeout(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()

	logger := &Logger{level: LevelDebug, out: log.New(io.Discard, "", 0)}
	done := make(chan struct{})
	go func() {
		_, _ = readBodySnippet(&http.Response{Body: pr}, logger, "req-stall", 1, 20*time.Millisecond)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("readBodySnippet did not stop on idle timeout")
	}
	if logs := strings.Join(logger.tail(10), "\n"); !strings.Contains(logs, "upstream body read error") {
		t.Fatalf("missing body read timeout log, got:\n%s", logs)
	}
}

func TestIdleTimeoutBodyClosesStalledRead(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	body := newIdleTimeoutBody(pr, 50*time.Millisecond)
	defer body.Close()

	errCh := make(chan error, 1)
	go func() {
		_, err := body.Read(make([]byte, 1))
		errCh <- err
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("stalled Read returned nil after idle timeout")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled Read did not return; idle timeout failed to close body")
	}
}

// TestIdleTimeoutBodyCloseIsIdempotent：Read 被空闲计时器踢掉之后再调到 Close，
// 不能重复关底层 body（部分上游的 ReadCloser 二次 Close 会返回干扰日志的错误）。
func TestIdleTimeoutBodyCloseIsIdempotent(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	body := newIdleTimeoutBody(pr, time.Hour)

	if err := body.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("second Close must be a no-op, got %v", err)
	}
	if _, err := body.Read(make([]byte, 1)); err == nil {
		t.Error("Read after Close must fail")
	}
}

// gzipString 压缩 s；测试辅助，失败只会是环境问题，直接 panic。
func gzipString(s string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(s)); err != nil {
		panic(err)
	}
	if err := zw.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// ---------------------------------------------------------------------------
// 配置
// ---------------------------------------------------------------------------

func TestDefaultConfigIsValid(t *testing.T) {
	if err := validateConfig(defaultConfig()); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
}

func TestValidateConfigAllowsUnlimited5xxRetries(t *testing.T) {
	cfg := defaultConfig()
	cfg.Max5xxRetries = -1
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("max5xxRetries=-1 (unlimited) must be valid: %v", err)
	}
}

func TestValidateConfigAllowsLarge5xxRetries(t *testing.T) {
	// 50 不是魔法上限：回归「填 50 只重试 20 次」的误报；真正的限制是客户端超时，
	// 不是配置校验。详见 TestE2E_Max5xxRetriesAbove20Honored。
	cfg := defaultConfig()
	cfg.Max5xxRetries = 50
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("max5xxRetries=50 must be valid: %v", err)
	}
}

func TestValidateConfigTrimsPatterns(t *testing.T) {
	cfg := defaultConfig()
	cfg.QuotaExhaustedPatterns = []string{"  credit_balance_exhausted  "}
	cfg.RateLimitPatterns = []string{"  rate_limit_exceeded  "}
	cfg.AmbiguousQuotaPatterns = []string{"  insufficient_quota  "}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("validateConfig: %v", err)
	}
	if cfg.QuotaExhaustedPatterns[0] != "credit_balance_exhausted" ||
		cfg.RateLimitPatterns[0] != "rate_limit_exceeded" ||
		cfg.AmbiguousQuotaPatterns[0] != "insufficient_quota" {
		t.Errorf("patterns not trimmed: %+v", cfg)
	}
}

func TestRepoConfigFileLoads(t *testing.T) {
	cfg, err := loadConfig("config.json")
	if err != nil {
		t.Fatalf("shipped config.json does not load: %v", err)
	}
	if cfg.AllowHttp {
		t.Error("shipped config must default allowHttp to false")
	}
	if cfg.Listen != "127.0.0.1:18888" || cfg.MaxBodyBytes != 16777216 || cfg.RetryAfterCapRatio != 4 {
		t.Errorf("shipped config drifted: %+v", cfg)
	}
	// shipped 默认值守卫（防止 config.json 漂移未同步测试）。
	// responseHeaderTimeoutSec=120：须覆盖 Cloudflare ~100s 才回 524 的场景；
	// max5xxRetries=5：按实测公益站 20–30s 单次尝试，6 次最坏 ~230s，openai SDK 默认 600s 内。
	if cfg.ResponseHeaderTimeoutSec != 120 {
		t.Errorf("shipped config responseHeaderTimeoutSec = %d, want 120", cfg.ResponseHeaderTimeoutSec)
	}
	// nonStreamResponseHeaderTimeoutSec=600：非流式要等整段生成完才出响应头，与 openai SDK 默认 600s 对齐
	if cfg.NonStreamResponseHeaderTimeoutSec != 600 {
		t.Errorf("shipped config nonStreamResponseHeaderTimeoutSec = %d, want 600", cfg.NonStreamResponseHeaderTimeoutSec)
	}
	// 透传路径（图片生成等慢接口）单独用 600s，不再被流式 120s 误杀
	if cfg.PassthroughResponseHeaderTimeoutSec != 600 {
		t.Errorf("shipped config passthroughResponseHeaderTimeoutSec = %d, want 600", cfg.PassthroughResponseHeaderTimeoutSec)
	}
	// body 空闲超时：10 分钟没有任何数据才踢连接，避免死连接永久占用 handler
	if cfg.ResponseBodyIdleTimeoutSec != 600 {
		t.Errorf("shipped config responseBodyIdleTimeoutSec = %d, want 600", cfg.ResponseBodyIdleTimeoutSec)
	}
	// insufficient_quota 不再硬编码，走可配置的模糊配额列表
	if len(cfg.AmbiguousQuotaPatterns) != 1 || cfg.AmbiguousQuotaPatterns[0] != "insufficient_quota" {
		t.Errorf("shipped ambiguousQuotaPatterns = %v, want [insufficient_quota]", cfg.AmbiguousQuotaPatterns)
	}
	if cfg.SmallRetryAfterFixed {
		t.Error("shipped config smallRetryAfterFixed must be false")
	}
	if cfg.Max5xxRetries != 5 {
		t.Errorf("shipped config max5xxRetries = %d, want 5", cfg.Max5xxRetries)
	}
	// shipped 日志守卫：单文件 gateway.log 只保留最近 100 行，防止文件无限增长
	if cfg.LogFile != "gateway.log" || cfg.LogMaxLines != 100 {
		t.Errorf("shipped log config drifted: file=%q max_lines=%d", cfg.LogFile, cfg.LogMaxLines)
	}
	// shipped 白名单守卫：增删上游域名时同步 config.json 与 docs/configuration.md
	gotHosts := map[string]bool{}
	for _, h := range cfg.AllowedUpstreamHosts {
		gotHosts[h] = true
	}
	for _, h := range []string{"developer.amd.com.cn", "token.sensenova.cn", "ai.gitee.com"} {
		if !gotHosts[h] {
			t.Errorf("shipped allowedUpstreamHosts missing %q (got %v)", h, cfg.AllowedUpstreamHosts)
		}
	}
	// shipped 改写规则守卫：SenseNova 图片接口必须注入去水印字段，Qwen Embedding 接口必须强制
	// dimensions=4096；增删规则时同步 config.json 与 docs/configuration.md
	if len(cfg.RequestRules) != 2 {
		t.Fatalf("shipped requestRules = %d, want 2", len(cfg.RequestRules))
	}
	rule := cfg.RequestRules[0]
	if rule.Name != "sensenova-image-no-watermark" ||
		rule.Match.UpstreamHost != "token.sensenova.cn" ||
		rule.Match.Path != "/v1/images/generations" {
		t.Errorf("shipped rule drifted: %+v", rule)
	}
	if string(rule.SetBody["watermark"]) != "false" || string(rule.SetBody["self_correction"]) != "true" {
		t.Errorf("shipped rule injections drifted: %v", rule.SetBody)
	}
	embedRule := cfg.RequestRules[1]
	if embedRule.Name != "qwen-embedding-dimensions-4096" ||
		embedRule.Match.UpstreamHost != "ai.gitee.com" ||
		embedRule.Match.Path != "/v1/embeddings" ||
		!strings.EqualFold(embedRule.Match.Method, "POST") {
		t.Errorf("shipped embedding rule drifted: %+v", embedRule)
	}
	if len(embedRule.SetBody) != 1 || string(embedRule.SetBody["dimensions"]) != "4096" {
		t.Errorf("shipped embedding rule injections drifted: %v", embedRule.SetBody)
	}
}

func TestValidateConfigRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"non-loopback", func(c *Config) { c.Listen = "0.0.0.0:18888" }},
		{"bad listen", func(c *Config) { c.Listen = "not-an-address" }},
		{"tiny body", func(c *Config) { c.MaxBodyBytes = 100 }},
		{"cap ratio 0", func(c *Config) { c.RetryAfterCapRatio = 0 }},
		{"cap ratio too large", func(c *Config) { c.RetryAfterCapRatio = maxRetryAfterCapRatio + 1 }},
		{"empty ramp", func(c *Config) { c.NormalRamp.DelaysMs = nil }},
		{"zero delay", func(c *Config) { c.NormalRamp.DelaysMs = []int{0} }},
		{"negative delay", func(c *Config) { c.AmbiguousRamp.DelaysMs = []int{-1} }},
		{"delay over max", func(c *Config) { c.NormalRamp.DelaysMs = []int{maxRampDelayMs + 1} }},
		{"jitter > 1", func(c *Config) { c.AmbiguousRamp.JitterRatio = 1.5 }},
		{"responseHeaderTimeoutSec=0", func(c *Config) { c.ResponseHeaderTimeoutSec = 0 }},
		{"responseHeaderTimeoutSec overflow", func(c *Config) { c.ResponseHeaderTimeoutSec = int(^uint(0) >> 1) }},
		{"nonStreamResponseHeaderTimeoutSec overflow", func(c *Config) { c.NonStreamResponseHeaderTimeoutSec = int(^uint(0) >> 1) }},
		{"passthroughResponseHeaderTimeoutSec overflow", func(c *Config) { c.PassthroughResponseHeaderTimeoutSec = int(^uint(0) >> 1) }},
		{"responseBodyIdleTimeoutSec overflow", func(c *Config) { c.ResponseBodyIdleTimeoutSec = int(^uint(0) >> 1) }},
		{"max5xxRetries=-2", func(c *Config) { c.Max5xxRetries = -2 }},
		{"nonStreamResponseHeaderTimeoutSec=-1", func(c *Config) { c.NonStreamResponseHeaderTimeoutSec = -1 }},
		{"whitelist with scheme", func(c *Config) { c.AllowedUpstreamHosts = []string{"https://api.example.com"} }},
		{"whitelist with path", func(c *Config) { c.AllowedUpstreamHosts = []string{"api.example.com/v1"} }},
		{"whitelist with userinfo", func(c *Config) { c.AllowedUpstreamHosts = []string{"user:pass@api.example.com"} }},
		{"whitelist with query", func(c *Config) { c.AllowedUpstreamHosts = []string{"api.example.com?x=1"} }},
		{"whitelist with comma", func(c *Config) { c.AllowedUpstreamHosts = []string{"api.example.com,evil.com"} }},
		{"whitelist empty entry", func(c *Config) { c.AllowedUpstreamHosts = []string{"", "api.example.com"} }},
		{"unknown logLevel", func(c *Config) { c.LogLevel = "inof" }},
		{"logFile with logMaxLines=0", func(c *Config) { c.LogFile = "x.log"; c.LogMaxLines = 0 }},
		{"logFile with logMaxLines too large", func(c *Config) { c.LogFile = "x.log"; c.LogMaxLines = 10001 }},
		{"empty quota pattern", func(c *Config) { c.QuotaExhaustedPatterns = []string{"ok", ""} }},
		{"blank rate pattern", func(c *Config) { c.RateLimitPatterns = []string{"   "} }},
		{"empty ambiguous pattern", func(c *Config) { c.AmbiguousQuotaPatterns = []string{""} }},
		{"negative passthrough timeout", func(c *Config) { c.PassthroughResponseHeaderTimeoutSec = -1 }},
		{"negative body idle timeout", func(c *Config) { c.ResponseBodyIdleTimeoutSec = -1 }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := defaultConfig()
			c.mutate(cfg)
			if err := validateConfig(cfg); err == nil {
				t.Error("expected validation error")
			}
		})
	}
}

func TestLoadConfig_MissingFileIsFatal(t *testing.T) {
	if _, err := loadConfig("definitely-missing-config.json"); err == nil {
		t.Error("missing config must return an error, not silently fall back to defaults")
	}
}

func TestLoadConfig_UnknownKeyRejects(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/config.json"
	// maxBodySize 是拼写错误（正确键为 maxBodyBytes）——未知键必须启动即报错，不静默忽略
	if err := os.WriteFile(path, []byte(`{"listen":"127.0.0.1:19999","maxBodySize":999}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err == nil {
		t.Error("unknown config key must fail loudly, not be silently ignored")
	}
}

func TestLoadConfig_EnvOverride(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/config.json"
	if err := os.WriteFile(path, []byte(`{"listen":"127.0.0.1:19999","logLevel":"warn"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LISTEN", "localhost:17777")
	t.Setenv("LOG_LEVEL", "error")
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Listen != "localhost:17777" || cfg.LogLevel != "error" {
		t.Errorf("env override failed: listen=%q level=%q", cfg.Listen, cfg.LogLevel)
	}
	// 未出现在 JSON 里的字段保留默认值
	if cfg.MaxBodyBytes != 16777216 {
		t.Errorf("defaults lost: maxBodyBytes=%d", cfg.MaxBodyBytes)
	}
	if cfg.NonStreamResponseHeaderTimeoutSec != 600 {
		t.Errorf("defaults lost: nonStreamResponseHeaderTimeoutSec=%d", cfg.NonStreamResponseHeaderTimeoutSec)
	}
}

func TestMainBindFailureExitsOneAndSkipsLogFile(t *testing.T) {
	// P1 回归：端口已被占用时必须 exit 1，且不得在 bind 之前创建/裁剪 gateway.log。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	dir := t.TempDir()
	logPath := filepath.Join(dir, "gateway.log")
	cfgPath := filepath.Join(dir, "config.json")
	raw, _ := json.Marshal(map[string]any{
		"listen":         ln.Addr().String(),
		"logFile":        logPath,
		"controlEnabled": false,
	})
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=TestHelperProcessMain")
	cmd.Env = append(os.Environ(), "GO_WANT_HELPER_MAIN=1", "HELPER_CONFIG="+cfgPath)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("helper main: want exit error, got %v; output=%s", err, out)
	}
	if exitErr.ExitCode() != 1 {
		t.Errorf("exit code = %d, want 1; output=%s", exitErr.ExitCode(), out)
	}
	if _, statErr := os.Stat(logPath); !os.IsNotExist(statErr) {
		t.Errorf("gateway.log was created before bind failure: statErr=%v", statErr)
	}
}

func TestHelperProcessMain(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_MAIN") != "1" {
		return
	}
	os.Args = []string{"llm-gateway", "-config", os.Getenv("HELPER_CONFIG")}
	main()
	os.Exit(0)
}

// TestMainVersionFlag：-version 必须在读配置 / 建日志之前打印版本并退出 0，
// 否则 CI 的 release 步骤（build 后立刻 `-version` 自检）会因为缺少 config.json 失败。
func TestMainVersionFlag(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=TestHelperProcessVersion")
	cmd.Env = append(os.Environ(), "GO_WANT_HELPER_VERSION=1")
	cmd.Dir = t.TempDir() // 故意不给 config.json，验证 -version 不依赖配置文件
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helper -version: %v; output=%s", err, out)
	}
	if want := "llm-gateway " + version; !strings.Contains(string(out), want) {
		t.Errorf("output = %q, want %q", out, want)
	}
}

func TestHelperProcessVersion(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_VERSION") != "1" {
		return
	}
	os.Args = []string{"llm-gateway", "-version"}
	main()
	os.Exit(0)
}
func TestLoadConfig_RejectsTrailingDataAndNonObject(t *testing.T) {
	cases := map[string]string{
		"trailing garbage": `{"listen":"127.0.0.1:19999"} trailing`,
		"second object":    `{"listen":"127.0.0.1:19999"}{"listen":"127.0.0.1:19998"}`,
		"null":             `null`,
		"null field":       `{"max5xxRetries":null}`,
		"null object":      `{"normalRamp":null}`,
		"array":            `[]`,
		"empty":            ``,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := loadConfig(path); err == nil {
				t.Fatalf("config %q must fail loudly, got nil error", content)
			}
		})
	}
}

func TestLoadConfig_AllowsNullRuleBodyValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	content := `{"requestRules":[{"name":"nullable","match":{"path":"/v1/images"},"setBody":{"x":null}}]}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err != nil {
		t.Fatalf("null setBody value must remain valid JSON rule content: %v", err)
	}
}

// ---------------------------------------------------------------------------
// 请求改写规则
// ---------------------------------------------------------------------------

// ruleConfig 在 testConfig 基础上挂载改写规则，避免每个用例重复三行赋值。
func ruleConfig(rules ...RequestRule) *Config {
	cfg := testConfig()
	cfg.RequestRules = rules
	return cfg
}

func TestValidHeaderValue(t *testing.T) {
	for _, value := range []string{"", "plain text", "tab\tvalue", "obs\x80text"} {
		if !validHeaderValue(value) {
			t.Errorf("validHeaderValue(%q) = false", value)
		}
	}
	for _, value := range []string{"a\x00b", "a\x1fb", "a\x7fb", "a\rb", "a\nb"} {
		if validHeaderValue(value) {
			t.Errorf("validHeaderValue(%q) = true", value)
		}
	}
}

func TestValidateRequestRulesAccepts(t *testing.T) {
	cfg := ruleConfig(
		RequestRule{
			Name:       "images",
			Match:      RuleMatch{UpstreamHost: "token.sensenova.cn", Path: "/v1/images/generations", Method: "POST"},
			SetBody:    map[string]json.RawMessage{"watermark": json.RawMessage("false")},
			SetHeaders: map[string]string{"X-Test": "1"},
		},
		RequestRule{
			Name:       "prefix-only",
			Match:      RuleMatch{Path: "/v1/", PathMatch: "prefix"},
			SetHeaders: map[string]string{"X-Test": "2"},
		},
	)
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid rules rejected: %v", err)
	}
}

func TestValidateRequestRulesRejects(t *testing.T) {
	valid := func() RequestRule {
		return RequestRule{
			Name:    "r1",
			Match:   RuleMatch{UpstreamHost: "api.example.com", Path: "/v1/images/generations", Method: "POST"},
			SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")},
		}
	}
	cases := []struct {
		name   string
		mutate func(*RequestRule)
	}{
		{"empty name", func(r *RequestRule) { r.Name = "" }},
		{"bad name charset", func(r *RequestRule) { r.Name = "has space" }},
		{"empty match", func(r *RequestRule) { r.Match = RuleMatch{} }},
		{"host with scheme", func(r *RequestRule) { r.Match.UpstreamHost = "https://api.example.com" }},
		{"host with path", func(r *RequestRule) { r.Match.UpstreamHost = "api.example.com/v1" }},
		{"path without slash", func(r *RequestRule) { r.Match.Path = "v1/images/generations" }},
		{"bad pathMatch", func(r *RequestRule) { r.Match.PathMatch = "regex" }},
		{"pathMatch without path", func(r *RequestRule) { r.Match.Path = ""; r.Match.PathMatch = "prefix" }},
		{"method whitespace", func(r *RequestRule) { r.Match.Method = "P OST" }},
		{"no injections", func(r *RequestRule) { r.SetBody = nil; r.SetHeaders = nil }},
		{"empty body key", func(r *RequestRule) { r.SetBody = map[string]json.RawMessage{"": json.RawMessage("true")} }},
		{"invalid JSON value", func(r *RequestRule) { r.SetBody = map[string]json.RawMessage{"x": json.RawMessage("{oops")} }},
		{"forbidden header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Content-Length": "1"} }},
		{"accept-encoding header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Accept-Encoding": "identity"} }},
		{"invalid header name", func(r *RequestRule) { r.SetHeaders = map[string]string{"Bad Header": "x"} }},
		{"header value CRLF", func(r *RequestRule) { r.SetHeaders = map[string]string{"X-Test": "a\r\nInjected: 1"} }},
		{"header value NUL", func(r *RequestRule) { r.SetHeaders = map[string]string{"X-Test": "a\x00b"} }},
		{"header value DEL", func(r *RequestRule) { r.SetHeaders = map[string]string{"X-Test": "a\x7fb"} }},
		{"keep-alive header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Keep-Alive": "timeout=5"} }},
		{"proxy-authorization header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Proxy-Authorization": "Bearer x"} }},
		{"trailer header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Trailer": "X-Trailer"} }},
		{"upgrade header", func(r *RequestRule) { r.SetHeaders = map[string]string{"Upgrade": "websocket"} }},
		{"duplicate header case", func(r *RequestRule) { r.SetHeaders = map[string]string{"X-Test": "1", "x-test": "2"} }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rule := valid()
			c.mutate(&rule)
			if err := validateConfig(ruleConfig(rule)); err == nil {
				t.Error("expected validation error")
			}
		})
	}
}

func TestValidateRequestRulesRejectsDuplicateName(t *testing.T) {
	rule := RequestRule{
		Name:       "dup",
		Match:      RuleMatch{Path: "/v1/images/generations"},
		SetHeaders: map[string]string{"X-Test": "1"},
	}
	cfg := ruleConfig(rule, rule)
	if err := validateConfig(cfg); err == nil {
		t.Error("duplicate rule name must fail validation")
	}
}

func TestMatchRules(t *testing.T) {
	rules := []RequestRule{
		{Name: "host-only", Match: RuleMatch{UpstreamHost: "API.Example.com:443"}},
		{Name: "prefix", Match: RuleMatch{Path: "/v1/images/", PathMatch: "prefix"}},
		{Name: "suffix", Match: RuleMatch{Path: "/messages", PathMatch: "suffix"}},
		{Name: "exact-method", Match: RuleMatch{Path: "/v1/images/generations", Method: "post"}},
	}
	cases := []struct {
		name, host, path, method string
		want                     []string
	}{
		{"host normalized", "api.example.com", "/v1/images/generations", "POST", []string{"host-only", "prefix", "exact-method"}},
		{"path mismatch", "api.example.com", "/v1/chat/completions", "POST", []string{"host-only"}},
		{"method mismatch", "api.example.com", "/v1/images/generations", "GET", []string{"host-only", "prefix"}},
		{"suffix match", "other.example.com", "/v1/messages", "POST", []string{"suffix"}},
		{"nothing matches", "other.example.com", "/v1/models", "GET", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			matched := matchRules(rules, c.host, c.path, c.method)
			got := make([]string, 0, len(matched))
			for _, rule := range matched {
				got = append(got, rule.Name)
			}
			if strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Errorf("matched = %v, want %v", got, c.want)
			}
		})
	}
}

func TestRewriteBody(t *testing.T) {
	body := []byte(`{"watermark":true,"n":9007199254740993,"nested":{"a":1},"model":"m"}`)
	rules := []*RequestRule{
		{SetBody: map[string]json.RawMessage{
			"watermark":       json.RawMessage("false"),
			"self_correction": json.RawMessage("true"),
		}},
		{SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")}}, // 后写覆盖前写
	}
	out, n, err := rewriteBody(body, rules)
	if err != nil {
		t.Fatalf("rewriteBody: %v", err)
	}
	if n != 3 {
		t.Errorf("injected = %d, want 3", n)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("rewritten body invalid: %v; %q", err, out)
	}
	if string(got["watermark"]) != "false" {
		t.Errorf("watermark = %q, want false", got["watermark"])
	}
	if string(got["self_correction"]) != "true" {
		t.Errorf("self_correction = %q, want true", got["self_correction"])
	}
	// RawMessage 原样保留未命中的值：大整数不丢精度、嵌套对象不被重新格式化
	if string(got["n"]) != "9007199254740993" {
		t.Errorf("n = %q, want exact 9007199254740993", got["n"])
	}
	if string(got["nested"]) != `{"a":1}` {
		t.Errorf("nested = %q, want unchanged {\"a\":1}", got["nested"])
	}
	if string(got["model"]) != `"m"` {
		t.Errorf("model = %q, want \"m\"", got["model"])
	}
}

func TestRewriteBodyRejectsNonObject(t *testing.T) {
	rules := []*RequestRule{{SetBody: map[string]json.RawMessage{"x": json.RawMessage("1")}}}
	for _, body := range []string{`[]`, `"str"`, `123`, `not json`, ``} {
		if _, _, err := rewriteBody([]byte(body), rules); err == nil {
			t.Errorf("body %q: expected error for non-object JSON", body)
		}
	}
}

func TestApplyRuleHeadersOverwrites(t *testing.T) {
	h := http.Header{}
	h.Set("X-Rule", "client")
	rules := []*RequestRule{
		{SetHeaders: map[string]string{"X-Rule": "r1"}},
		{SetHeaders: map[string]string{"X-Rule": "r2"}},
	}
	if n := applyRuleHeaders(h, rules); n != 2 {
		t.Errorf("applied = %d, want 2", n)
	}
	if got := h.Values("X-Rule"); len(got) != 1 || got[0] != "r2" {
		t.Errorf("X-Rule = %v, want single value r2", got)
	}
}

// ---------------------------------------------------------------------------
// 端到端
// ---------------------------------------------------------------------------

// e2ePost 起 upstream + 网关，POST body 到 path 并读完响应（两个 server 由 t.Cleanup 关闭）。
// 请求带 openai SDK（httpx）同款的 Accept-Encoding，让压缩相关的回归对所有用例生效。
func e2ePost(t *testing.T, cfg *Config, upstream http.HandlerFunc, path, body string) (int, http.Header, []byte) {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)
	gw := startGateway(t, cfg)
	t.Cleanup(gw.Close)

	req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, path), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, got
}

// captureBodyUpstream 返回一个只记录最近一次请求体、回 200 的上游 handler 与读取函数，
// 「命中规则但正文原样转发」类用例共用，省去各自复制 mutex。
func captureBodyUpstream() (http.HandlerFunc, func() []byte) {
	var mu sync.Mutex
	var body []byte
	handler := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		body = b
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
	read := func() []byte {
		mu.Lock()
		defer mu.Unlock()
		return body
	}
	return handler, read
}

// parseUpstreamError 解析网关包装出的 OpenAI 兼容错误体，返回 message 与 type。
func parseUpstreamError(t *testing.T, body []byte) (message, typ string) {
	t.Helper()
	var parsed struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("body is not valid JSON: %v; body = %q", err, body)
	}
	return parsed.Error.Message, parsed.Error.Type
}

// failThenSSE 供「重试 N 次后成功」类端到端用例复用：前 failN 次调用按 fail 响应，
// 其后回 SSE 200（"data: ok\n\n"）。calls 由调用方持有，便于测试结束后断言上游调用次数。
func failThenSSE(calls *int32, fail func(w http.ResponseWriter, r *http.Request), failN int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(calls, 1) <= failN {
			fail(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: ok\n\n"))
	}
}

// dropConn 模拟网络层瞬断：不做任何 HTTP 响应，直接劫持并关闭 TCP 连接，
// 让网关的 client.Do 收到 EOF / connection reset 这类传输层错误（无状态码可读）。
func dropConn(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Error("test upstream does not support hijack")
		return
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	conn.Close()
}

// assertWrappedJSON 断言网关把 HTML 错误页包装为 OpenAI 兼容 JSON：Content-Type 覆写、
// Content-Encoding 摘除（新 body 是明文）、type=upstream_error 且 message 含上游状态码。
func assertWrappedJSON(t *testing.T, h http.Header, body []byte, upstreamCode int) {
	t.Helper()
	if ct := h.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content-type = %q, want application/json", ct)
	}
	if ce := h.Get("Content-Encoding"); ce != "" {
		t.Errorf("content-encoding = %q, must be stripped when wrapping to plain JSON", ce)
	}
	msg, typ := parseUpstreamError(t, body)
	if typ != "upstream_error" || !strings.Contains(msg, strconv.Itoa(upstreamCode)) {
		t.Errorf("wrapped error = (%q, %q), want upstream_error mentioning %d", msg, typ, upstreamCode)
	}
}

func TestE2E_RetryThenSuccess(t *testing.T) {
	var calls int32
	status, _, body := e2ePost(t, testConfig(), failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_exceeded"}}`))
	}, 2), "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if string(body) != "data: ok\n\n" {
		t.Errorf("body = %q", body)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("upstream calls = %d, want 3", got)
	}
}

func TestE2E_QuotaExhaustedPassthrough(t *testing.T) {
	var calls int32
	status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Retry-After", "30")
		w.Header().Set("Content-Encoding", "identity")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"insufficient_quota","code":"credit_balance_exhausted"}}`))
	}, "/v1/chat/completions", `{}`)

	if status != http.StatusTooManyRequests {
		t.Fatalf("status = %d", status)
	}
	if h.Get("Retry-After") != "30" {
		t.Error("Retry-After not preserved")
	}
	if h.Get("Content-Encoding") != "identity" {
		t.Error("Content-Encoding must survive stage 2")
	}
	if got := h.Get("X-Should-Retry"); got != "false" {
		t.Errorf("X-Should-Retry = %q, want false (配额耗尽，SDK 不得再重发)", got)
	}
	if got, want := h.Get("Content-Length"), strconv.Itoa(len(body)); got != want {
		t.Errorf("Content-Length = %q, want %q", got, want)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("quota exhausted must NOT retry, got %d calls", got)
	}
}

// TestE2E_AmbiguousQuotaUsesAmbiguousRamp：insufficient_quota 属「模糊配额」——必须走
// ambiguousRamp 且继续重试。两条 ramp 给不同的 base 延迟（1ms / 2ms），用日志里的 ramp_ms 断言。
func TestE2E_AmbiguousQuotaUsesAmbiguousRamp(t *testing.T) {
	cfg := testConfig()
	cfg.NormalRamp = RampConfig{DelaysMs: []int{1}, JitterRatio: 0}
	cfg.AmbiguousRamp = RampConfig{DelaysMs: []int{2}, JitterRatio: 0}

	ctl := testControl(false)
	ctl.logger = &Logger{level: LevelInfo, out: log.New(io.Discard, "", 0)}

	var calls int32
	up := httptest.NewServer(failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"insufficient_quota"}}`))
	}, 1))
	t.Cleanup(up.Close)
	gw := startGatewayWithControl(t, cfg, newUpstreamClients(10*time.Second, 10*time.Second), ctl)
	t.Cleanup(gw.Close)

	req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, "/v1/chat/completions"), strings.NewReader(`{"model":"x","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK || string(body) != "data: ok\n\n" {
		t.Fatalf("status = %d, body = %q", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("upstream calls = %d, want 2 (ambiguous quota must retry once)", got)
	}
	logs := strings.Join(ctl.logger.tail(logRingSize), "\n")
	if !strings.Contains(logs, "class=ambiguous_quota") {
		t.Errorf("classifier log missing class=ambiguous_quota:\n%s", logs)
	}
	if !strings.Contains(logs, "ramp_ms=2") {
		t.Errorf("ambiguousRamp not used (want ramp_ms=2):\n%s", logs)
	}
}

func TestE2E_QuotaPassthroughTruncated(t *testing.T) {
	// >64KB 的配额耗尽响应体按 max429BodyBytes 截断副本透传（README 已记录的限制）：
	// Content-Length 按截断后长度重写，且不得重试。
	bigBody := `{"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"` +
		strings.Repeat("x", 80<<10) + `"}}`
	var calls int32
	status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(bigBody))
	}, "/v1/chat/completions", `{}`)

	if status != http.StatusTooManyRequests {
		t.Fatalf("status = %d", status)
	}
	if len(body) != max429BodyBytes {
		t.Errorf("body len = %d, want truncated to %d", len(body), max429BodyBytes)
	}
	if got, want := h.Get("Content-Length"), strconv.Itoa(max429BodyBytes); got != want {
		t.Errorf("Content-Length = %q, want %q", got, want)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("quota exhausted must NOT retry, got %d calls", got)
	}
}

// gzipIfAccepted：客户端声明接受 gzip 就回 gzip 压缩体（Content-Encoding: gzip），模拟真实上游 / CDN。
// 载荷必须大到真的被压缩——gzip 对几十字节的输入是原样存储，压缩字节里仍含明文，用例会变成空测。
func gzipIfAccepted(w http.ResponseWriter, r *http.Request, status int, body string) {
	w.Header().Set("Content-Type", "text/html")
	if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
		return
	}
	gz := gzipString(body)
	if bytes.Contains(gz, []byte(body[:64])) {
		panic("test payload is stored uncompressed by gzip; make it larger/repetitive")
	}
	w.Header().Set("Content-Encoding", "gzip")
	w.WriteHeader(status)
	_, _ = w.Write(gz)
}

// 真实 Cloudflare 错误页有几 KB，gzip 后不含任何明文标签。
var cfLike524Page = "<!DOCTYPE html><html><head><title>upstream.example | 524: Timeout occurred</title></head><body>" +
	strings.Repeat("<p>error code: 524</p>", 100) + "</body></html>"

func TestE2E_Compressed429QuotaNotInfiniteRetry(t *testing.T) {
	// openai SDK 默认带 Accept-Encoding；若网关原样转发，压缩的配额耗尽 429 永远分类不出
	// ClassQuotaExhausted → 无限重试。网关必须让 Transport 透明解压后再分类。
	quotaBody := `{"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"` +
		strings.Repeat("Your credit balance is too low to access the API. ", 30) + `"}}`
	var calls int32
	status, _, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		// 兜底：若回归成无限重试，第 50 次后放行 200 让用例快速失败，而不是挂到 go test 超时。
		if atomic.AddInt32(&calls, 1) > 50 {
			w.WriteHeader(http.StatusOK)
			return
		}
		gzipIfAccepted(w, r, http.StatusTooManyRequests, quotaBody)
	}, "/v1/chat/completions", `{}`)

	if status != http.StatusTooManyRequests {
		t.Fatalf("status = %d, body = %q (compressed quota error must not loop)", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("compressed quota_exhausted must NOT retry, got %d calls", got)
	}
}

func TestE2E_Compressed5xxHTMLWrappedAsJSON(t *testing.T) {
	// 主用例回归：gzip 压缩的 524 HTML 错误页也必须被包装成 JSON，不得漏到 agent。
	status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		gzipIfAccepted(w, r, 524, cfLike524Page)
	}, "/v1/chat/completions", `{}`)

	if status != 524 {
		t.Fatalf("status = %d, want 524", status)
	}
	assertWrappedJSON(t, h, body, 524)
	if got := h.Get("X-Should-Retry"); got != "false" {
		t.Errorf("X-Should-Retry = %q, want false (网关已重试耗尽，SDK 不得再重发)", got)
	}
}

// TestE2E_RetryPathsCovered：/responses、/messages 与带尾部斜杠的 chat 路径都走重试循环；
// 转发给上游的路径（含尾部斜杠）保持原样。
func TestE2E_529WrappedAsJSON(t *testing.T) {
	// Anthropic 529 overloaded_error 也是链路层过载，必须进重试预算并在耗尽后包装成 JSON。
	status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(529)
		_, _ = w.Write([]byte("<html><body>overloaded</body></html>"))
	}, "/v1/messages", `{}`)

	if status != 529 {
		t.Fatalf("status = %d, want 529", status)
	}
	assertWrappedJSON(t, h, body, 529)
	if got := h.Get("X-Should-Retry"); got != "false" {
		t.Errorf("X-Should-Retry = %q, want false", got)
	}
}

func TestE2E_RedirectLocationStripped(t *testing.T) {
	// 3xx 的状态码保留，但 Location 必须摘掉：否则客户端 SDK 可能自动跟随，
	// 绕过网关白名单/重试直达 Location 主机。重试路径与透传路径都要覆盖。
	for _, path := range []string{"/v1/chat/completions", "/v1/models"} {
		t.Run(path, func(t *testing.T) {
			var secondCalls int32
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&secondCalls, 1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("should not be reached"))
			}))
			defer second.Close()

			status, h, _ := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", second.URL+"/steal")
				w.WriteHeader(http.StatusFound)
			}, path, `{}`)

			if status != http.StatusFound {
				t.Fatalf("status = %d, want 302 (must not follow redirect)", status)
			}
			if got := h.Get("Location"); got != "" {
				t.Errorf("Location = %q, want stripped", got)
			}
			if got := atomic.LoadInt32(&secondCalls); got != 0 {
				t.Errorf("redirect target called %d times, want 0", got)
			}
		})
	}
}

// TestE2E_RetryPathsCovered：/responses、/messages 与带尾部斜杠的 chat 路径都走重试循环；
// 转发给上游的路径（含尾部斜杠）保持原样。
func TestE2E_RetryPathsCovered(t *testing.T) {
	for _, path := range []string{"/v1/responses", "/v1/messages", "/v1/chat/completions/"} {
		t.Run(path, func(t *testing.T) {
			var calls int32
			var mu sync.Mutex
			var seenPath string
			status, _, body := e2ePost(t, testConfig(), failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seenPath = r.URL.Path
				mu.Unlock()
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_exceeded"}}`))
			}, 1), path, `{"model":"x","stream":true}`)

			if status != http.StatusOK || string(body) != "data: ok\n\n" {
				t.Fatalf("status = %d, body = %q", status, body)
			}
			if got := atomic.LoadInt32(&calls); got != 2 {
				t.Errorf("upstream calls = %d, want 2 (one 429 retry then success)", got)
			}
			mu.Lock()
			gotPath := seenPath
			mu.Unlock()
			if gotPath != path {
				t.Errorf("upstream path = %q, want %q", gotPath, path)
			}
		})
	}
}

// TestE2E_GeminiRetryPathsCovered：Gemini / Vertex 的 :generateContent 与
// :streamGenerateContent 也走重试循环（429 → 重试 → 200），且路径原样转发。
func TestE2E_GeminiRetryPathsCovered(t *testing.T) {
	for _, path := range []string{
		"/v1beta/models/gemini-2.5-pro:generateContent",
		"/v1beta/models/gemini-2.5-pro:streamGenerateContent",
	} {
		t.Run(path, func(t *testing.T) {
			var calls int32
			var mu sync.Mutex
			var seenPath string
			status, _, body := e2ePost(t, testConfig(), failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seenPath = r.URL.Path
				mu.Unlock()
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":{"code":429,"message":"Resource exhausted","status":"RESOURCE_EXHAUSTED"}}`))
			}, 1), path, `{"contents":[{"parts":[{"text":"hi"}]}]}`)

			if status != http.StatusOK || string(body) != "data: ok\n\n" {
				t.Fatalf("status = %d, body = %q", status, body)
			}
			if got := atomic.LoadInt32(&calls); got != 2 {
				t.Errorf("upstream calls = %d, want 2 (one 429 retry then success)", got)
			}
			mu.Lock()
			gotPath := seenPath
			mu.Unlock()
			if gotPath != path {
				t.Errorf("upstream path = %q, want %q", gotPath, path)
			}
		})
	}
}

// TestE2E_GeminiAltSSEUsesStreamTimeout：Gemini 的流式标志是 query 的 alt=sse，
// 不是 body 的 "stream": true。带 alt=sse 必须选流式 client（短头超时），
// 不带则按非流式拿长超时。上游统一 300ms 才出响应头来区分两条路径。
func TestE2E_GeminiAltSSEUsesStreamTimeout(t *testing.T) {
	slow := func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"candidates":[]}`))
	}
	cfg := testConfig()
	cfg.Max5xxRetries = 0 // 只验证超时选择；超时属网络错误，会被重试带偏
	gw := startGatewayWith(t, cfg, newUpstreamClients(50*time.Millisecond, 3*time.Second))
	defer gw.Close()
	up := httptest.NewServer(http.HandlerFunc(slow))
	defer up.Close()

	post := func(path string) (*http.Response, []byte) {
		req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, path), strings.NewReader(`{"contents":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		return resp, got
	}

	resp, body := post("/v1beta/models/g:streamGenerateContent?alt=sse")
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("alt=sse: status = %d, body = %q, want 502 (stream 50ms timeout)", resp.StatusCode, body)
	}
	resp, body = post("/v1beta/models/g:streamGenerateContent")
	if resp.StatusCode != http.StatusOK {
		t.Errorf("no alt=sse: status = %d, body = %q, want 200 (non-stream 3s timeout)", resp.StatusCode, body)
	}
}

// TestE2E_NonStreamHeaderTimeout：流式请求用短的 responseHeaderTimeoutSec，非流式用
// nonStreamResponseHeaderTimeoutSec。上游 300ms 才出响应头：流式（50ms 上限）被兜底成 502，
// 非流式（3s 上限）正常拿到 200。超时属网络错误、也会被重试（见 TestE2E_NetworkError*），
// 本用例只验证超时选择，故显式关掉重试预算。
func TestE2E_NonStreamHeaderTimeout(t *testing.T) {
	slow := func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}
	cfg := testConfig()
	cfg.Max5xxRetries = 0
	gw := startGatewayWith(t, cfg, newUpstreamClients(50*time.Millisecond, 3*time.Second))
	defer gw.Close()
	up := httptest.NewServer(http.HandlerFunc(slow))
	defer up.Close()

	// post 以给定 body 请求 /v1/messages，读完并关闭响应体后返回响应与 body。
	post := func(body string) (*http.Response, []byte) {
		req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, "/v1/messages"), strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		return resp, got
	}

	resp, _ := post(`{"stream":true}`)
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("stream request: status = %d, want 502 (short timeout)", resp.StatusCode)
	}
	if resp.Header.Get("X-Should-Retry") != "" {
		t.Error("network-error 502 must NOT carry X-Should-Retry: false; SDK retry stays as the safety net")
	}

	resp, body := post(`{"stream":false}`)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("non-stream request: status = %d, body = %q, want 200 (long timeout)", resp.StatusCode, body)
	}
}

func TestE2E_PassthroughHeaderTimeout(t *testing.T) {
	// 透传路径不再固定用流式 120s：images / models 等慢接口可单独配置更长的头超时。
	slow := func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}
	cfg := testConfig()
	cfg.Max5xxRetries = 0
	clients := newUpstreamClients(3*time.Second, 3*time.Second)
	clients.passthrough = newHTTPClient(50 * time.Millisecond)
	gw := startGatewayWith(t, cfg, clients)
	defer gw.Close()
	up := httptest.NewServer(http.HandlerFunc(slow))
	defer up.Close()

	resp, err := http.Get(gatewayTarget(gw, up, "/v1/models"))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, body = %q; want 502 from passthrough 50ms timeout", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Should-Retry") != "" {
		t.Error("network-error 502 must NOT carry X-Should-Retry")
	}
}

func TestE2E_Max5xxRetriesAbove20Honored(t *testing.T) {
	// 回归「max5xxRetries=50 只重试 20 次」的误报：当前实现没有 20 的硬上限，
	// 真正的限制通常来自客户端 / SDK 的整请求超时（见 README 时间预算）。
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = 50
	status, _, body := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("plain 503"))
	}, "/v1/chat/completions", `{}`)

	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 51 {
		t.Errorf("upstream calls = %d, want 51 (1 initial + 50 retries); a 20 cap is a bug", got)
	}
}

func TestE2E_ExpectHeaderStripped(t *testing.T) {
	// RFC 7231：代理不得转发 Expect；否则上游请求会白等 ExpectContinueTimeout（1s）
	var mu sync.Mutex
	var gotExpects []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotExpects = append(gotExpects, r.Header.Get("Expect"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	gw := startGateway(t, testConfig())
	defer gw.Close()

	// chat 路径（重试循环）与 passthrough 路径都要剥掉 Expect
	for _, path := range []string{"/v1/chat/completions", "/v1/models"} {
		req, _ := http.NewRequest(http.MethodPost, gatewayTarget(gw, upstream, path),
			strings.NewReader(`{"x":1}`))
		req.Header.Set("Expect", "100-continue")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status = %d, body = %q", path, resp.StatusCode, body)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotExpects) != 2 {
		t.Fatalf("upstream saw %d requests, want 2", len(gotExpects))
	}
	for i, e := range gotExpects {
		if e != "" {
			t.Errorf("request %d: Expect header leaked to upstream: %q", i, e)
		}
	}
}

// TestE2E_NetworkErrorZeroBudget502：max5xxRetries=0 时网络错误与 5xx 一致、不重试，
// 单次尝试即回 502（上游端口 1 无服务，连接被拒）。
func TestE2E_NetworkErrorZeroBudget502(t *testing.T) {
	cfg := testConfig()
	cfg.Max5xxRetries = 0
	gw := startGateway(t, cfg)
	defer gw.Close()

	// 端口 1 几乎肯定无服务；allowHttp=true 放行 http:// 前缀
	target := gw.URL + "/http://127.0.0.1:1/v1/chat/completions"
	resp, err := http.Post(target, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %q", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "upstream request failed") {
		t.Errorf("body = %q", body)
	}
}

func TestE2E_5xxRetryThenSuccess(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = 1
	status, _, body := e2ePost(t, cfg, failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html><body>502 Bad Gateway</body></html>"))
	}, 1), "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("upstream calls = %d, want 2 (one 502 retry then success)", got)
	}
}

func TestE2E_5xxHTMLWrappedAsJSON(t *testing.T) {
	status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) { // Max5xxRetries 默认 0，不重试
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte("<!DOCTYPE html><html><body>504 Gateway Timeout</body></html>"))
	}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", status)
	}
	assertWrappedJSON(t, h, body, http.StatusGatewayTimeout)
}

func TestE2E_524RetryAndWrap(t *testing.T) {
	t.Run("retry then success", func(t *testing.T) {
		var calls int32
		cfg := testConfig()
		cfg.Max5xxRetries = 1
		status, _, body := e2ePost(t, cfg, failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(524)
			_, _ = w.Write([]byte("<html><body>error code: 524</body></html>"))
		}, 1), "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

		if status != http.StatusOK {
			t.Fatalf("status = %d, body = %q", status, body)
		}
		if got := atomic.LoadInt32(&calls); got != 2 {
			t.Errorf("upstream calls = %d, want 2 (one 524 retry then success)", got)
		}
	})

	t.Run("HTML wrapped as JSON when retries exhausted", func(t *testing.T) {
		status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) { // testConfig 走代码默认 Max5xxRetries=0，不重试
			// 真实压缩的 HTML：包装后 body 是明文 JSON，上游的 Content-Encoding: gzip 必须被摘掉
			gzipIfAccepted(w, r, 524, cfLike524Page)
		}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

		if status != 524 {
			t.Fatalf("status = %d, want 524", status)
		}
		assertWrappedJSON(t, h, body, 524)
	})
}

// TestE2E_NetworkErrorRetriedThenOK：第 1 次连接被硬断（没有任何状态码），第 2 次正常。
// 网络层错误必须进入重试，而不是像「非 5xx」那样直接回 502。
func TestE2E_NetworkErrorRetriedThenOK(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = 2
	upstream := failThenSSE(&calls, func(w http.ResponseWriter, _ *http.Request) {
		dropConn(t, w)
	}, 1)
	status, _, body := e2ePost(t, cfg, upstream, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("upstream calls = %d, want 2 (one network error retry then success)", got)
	}
}

// TestE2E_NetworkErrorBudgetExhausted：连接每次都断，预算耗尽后回 502。
// 该 502 不带 X-Should-Retry——SDK 自己的 max_retries 是最后的兜底。
func TestE2E_NetworkErrorBudgetExhausted(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = 2
	status, h, body := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		dropConn(t, w)
	}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", status)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("upstream calls = %d, want 3 (1 attempt + 2 retries)", got)
	}
	if !strings.Contains(string(body), "upstream request failed") {
		t.Errorf("body = %q, want upstream request failure message", body)
	}
	if h.Get("X-Should-Retry") != "" {
		t.Error("exhausted network-error 502 must NOT carry X-Should-Retry: false")
	}
}

// TestE2E_NetworkErrorShares5xxBudget：524 与网络错误共用一份预算（Max5xxRetries=2）。
// 第 1 次 524、第 2 次断连已花完全部额度，第 3 次 502 必须直接返回而不是再重试；
// 若两种错误各自计数，调用次数会超过 3。
func TestE2E_NetworkErrorShares5xxBudget(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = 2
	status, _, body := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(524)
			_, _ = w.Write([]byte("<html><body>error code: 524</body></html>"))
		case 2:
			dropConn(t, w)
		default:
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("plain 502"))
		}
	}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", status)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("upstream calls = %d, want 3 (budget shared by 524 and network error)", got)
	}
	if !strings.Contains(string(body), "plain 502") {
		t.Errorf("body = %q, want the third attempt's plain-text 502 passthrough", body)
	}
}

// TestRetryNetworkFailureClientGone：agent 已断（ctx 取消）时不睡眠、不重试，
// 直接交还 ctx 错误，由 writeUpstreamFailure 静默收手。
func TestRetryNetworkFailureClientGone(t *testing.T) {
	cfg := testConfig()
	cfg.Max5xxRetries = 5
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rampIndex, hardRetries := 0, 0
	retried, err := retryNetworkFailure(ctx, io.ErrUnexpectedEOF, &rampIndex, &hardRetries, cfg, testLogger(), "req", 1)
	if retried {
		t.Error("retried = true, want false when client is gone")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestHardRetryExhausted(t *testing.T) {
	cases := []struct {
		budget, used int
		want         bool
	}{
		{0, 0, true},
		{5, 4, false},
		{5, 5, true},
		{-1, 1000, false},
	}
	for _, c := range cases {
		cfg := &Config{Max5xxRetries: c.budget}
		if got := hardRetryExhausted(cfg, c.used); got != c.want {
			t.Errorf("budget=%d used=%d: got %v, want %v", c.budget, c.used, got, c.want)
		}
	}
}

// TestRetryNetworkFailureUnlimited：-1 时预算永不耗尽，即使已重试 1000 次仍继续。
func TestRetryNetworkFailureUnlimited(t *testing.T) {
	cfg := testConfig()
	cfg.Max5xxRetries = -1
	rampIndex, hardRetries := 0, 1000

	retried, err := retryNetworkFailure(context.Background(), io.ErrUnexpectedEOF, &rampIndex, &hardRetries, cfg, testLogger(), "req", 1)
	if err != nil || !retried {
		t.Fatalf("unlimited budget must keep retrying: retried=%v err=%v", retried, err)
	}
	if hardRetries != 1001 {
		t.Errorf("hardRetries = %d, want 1001", hardRetries)
	}
}

func TestRetryGatewayFailureUnlimited(t *testing.T) {
	cfg := testConfig()
	cfg.Max5xxRetries = -1
	rampIndex, hardRetries := 0, 1000
	resp := &http.Response{StatusCode: http.StatusGatewayTimeout, Header: http.Header{}}

	retried, err := retryGatewayFailure(context.Background(), resp, &rampIndex, &hardRetries, cfg, testLogger(), "req", 1)
	if err != nil || !retried {
		t.Fatalf("unlimited budget must keep retrying: retried=%v err=%v", retried, err)
	}
	if hardRetries != 1001 {
		t.Errorf("hardRetries = %d, want 1001", hardRetries)
	}
}

func TestE2E_Unlimited5xxRetries(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = -1
	status, _, body := e2ePost(t, cfg, failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("plain 503"))
	}, 7), "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 8 {
		t.Errorf("upstream calls = %d, want 8 (7 retries beyond the old finite budget)", got)
	}
}

func TestE2E_UnlimitedNetworkErrorRetries(t *testing.T) {
	var calls int32
	cfg := testConfig()
	cfg.Max5xxRetries = -1
	status, _, body := e2ePost(t, cfg, failThenSSE(&calls, func(w http.ResponseWriter, r *http.Request) {
		dropConn(t, w)
	}, 7), "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %q", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 8 {
		t.Errorf("upstream calls = %d, want 8", got)
	}
}

func TestE2E_52xFamilyWrappedAsJSON(t *testing.T) {
	// 520–526 全段与 524 同路：耗尽（此处 Max5xxRetries=0 即首次）后 HTML 包装为 JSON。
	// 分支入口（isGatewayFailure）由此验证；重试行为与 524 共享同一分支，由
	// TestE2E_524RetryAndWrap/retry_then_success 覆盖。
	for _, code := range []int{520, 521, 522, 523, 525, 526} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			status, h, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(code)
				_, _ = w.Write([]byte("<html><body>error code: " + strconv.Itoa(code) + "</body></html>"))
			}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

			if status != code {
				t.Errorf("status = %d, want %d", status, code)
			}
			assertWrappedJSON(t, h, body, code)
		})
	}
}

func TestE2E_5xxJSONPassthrough(t *testing.T) {
	const upstreamBody = `{"error":{"message":"upstream boom","code":502}}`
	status, _, body := e2ePost(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(upstreamBody))
	}, "/v1/chat/completions", `{"model":"gpt-4o-mini"}`)

	if status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", status)
	}
	if string(body) != upstreamBody {
		t.Errorf("body = %q, want passthrough %q", body, upstreamBody)
	}
}

func TestE2E_PassthroughNoRetry(t *testing.T) {
	var mu sync.Mutex
	var gotAuth, gotTE string
	var gotCL int64
	var calls int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotTE = strings.Join(r.TransferEncoding, ",")
		gotCL = r.ContentLength
		mu.Unlock()
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusTooManyRequests) // 非 chat 路径不得重试
		_, _ = w.Write([]byte("raw upstream 429"))
	}))
	defer upstream.Close()

	cfg := testConfig()
	gw := startGateway(t, cfg)
	defer gw.Close()

	req, _ := http.NewRequest(http.MethodPost, gatewayTarget(gw, upstream, "/v1/models"),
		strings.NewReader(`{"x":1}`))
	req.Header.Set("Authorization", "Bearer sk-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusTooManyRequests || string(body) != "raw upstream 429" {
		t.Fatalf("passthrough broken: status=%d body=%q", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("passthrough must not retry, got %d calls", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotAuth != "Bearer sk-test" {
		t.Errorf("Authorization not forwarded: %q", gotAuth)
	}
	if gotTE != "" {
		t.Errorf("Content-Length degraded to chunked: TE=%q CL=%d", gotTE, gotCL)
	}
	if gotCL <= 0 {
		t.Errorf("upstream saw ContentLength=%d, want >0", gotCL)
	}
}

func TestE2E_RewriteBodyOnRetryPath(t *testing.T) {
	var mu sync.Mutex
	var gotBody []byte
	cfg := ruleConfig(RequestRule{
		Name:  "force-no-watermark",
		Match: RuleMatch{Path: "/v1/chat/completions", Method: "POST"},
		SetBody: map[string]json.RawMessage{
			"watermark":       json.RawMessage("false"),
			"self_correction": json.RawMessage("true"),
		},
	})

	status, _, body := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody = b
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: ok\n\n"))
	}, "/v1/chat/completions", `{"model":"m","watermark":true,"keep":"yes"}`)

	if status != http.StatusOK || string(body) != "data: ok\n\n" {
		t.Fatalf("status=%d body=%q", status, body)
	}
	mu.Lock()
	defer mu.Unlock()
	var got map[string]json.RawMessage
	if err := json.Unmarshal(gotBody, &got); err != nil {
		t.Fatalf("upstream body is not JSON: %v; %q", err, gotBody)
	}
	if string(got["watermark"]) != "false" {
		t.Errorf("watermark = %q, want false (overwrite)", got["watermark"])
	}
	if string(got["self_correction"]) != "true" {
		t.Errorf("self_correction = %q, want true", got["self_correction"])
	}
	if string(got["keep"]) != `"yes"` || string(got["model"]) != `"m"` {
		t.Errorf("untouched fields lost: %q", gotBody)
	}
}

func TestE2E_RewriteBodyOnPassthroughPath(t *testing.T) {
	const upstreamResp = `{"created":1,"data":[]}`
	var mu sync.Mutex
	var gotBody []byte
	var gotCL int64
	cfg := ruleConfig(RequestRule{
		Name:  "sensenova-image-no-watermark",
		Match: RuleMatch{Path: "/v1/images/generations", Method: "POST"},
		SetBody: map[string]json.RawMessage{
			"watermark":       json.RawMessage("false"),
			"self_correction": json.RawMessage("true"),
		},
	})

	status, _, body := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody = b
		gotCL = r.ContentLength
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(upstreamResp))
	}, "/v1/images/generations", `{"prompt":"cat","watermark":true}`)

	if status != http.StatusOK || string(body) != upstreamResp {
		t.Fatalf("status=%d body=%q", status, body)
	}
	mu.Lock()
	defer mu.Unlock()
	var got map[string]json.RawMessage
	if err := json.Unmarshal(gotBody, &got); err != nil {
		t.Fatalf("upstream body is not JSON: %v; %q", err, gotBody)
	}
	if string(got["watermark"]) != "false" || string(got["self_correction"]) != "true" {
		t.Errorf("injection missing: %q", gotBody)
	}
	if string(got["prompt"]) != `"cat"` {
		t.Errorf("prompt lost: %q", gotBody)
	}
	if gotCL != int64(len(gotBody)) || gotCL <= 0 {
		t.Errorf("ContentLength = %d, want %d", gotCL, len(gotBody))
	}
}

func TestE2E_RewriteHeadersOnBothPaths(t *testing.T) {
	for _, path := range []string{"/v1/chat/completions", "/v1/images/generations"} {
		t.Run(path, func(t *testing.T) {
			var mu sync.Mutex
			var got []string
			cfg := ruleConfig(RequestRule{
				Name:       "inject-header",
				Match:      RuleMatch{Path: path},
				SetHeaders: map[string]string{"X-Rule": "gateway"},
			})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				got = r.Header.Values("X-Rule")
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			}))
			defer up.Close()
			gw := startGateway(t, cfg)
			defer gw.Close()

			req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, path), strings.NewReader(`{"x":1}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Rule", "client") // 同名头必须被覆盖，而不是追加
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			_, _ = io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d", resp.StatusCode)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(got) != 1 || got[0] != "gateway" {
				t.Errorf("upstream X-Rule = %v, want [gateway]", got)
			}
		})
	}
}

func TestE2E_RuleHeaderSurvivesConnectionToken(t *testing.T) {
	// 客户端可以用 Connection: X-Rule 让网关的 delHopByHop 删掉同名头；
	// 重试路径必须先清理再注入规则头，否则 X-Rule 注入会被静默吞掉。
	var mu sync.Mutex
	var got string
	cfg := ruleConfig(RequestRule{
		Name:       "inject-header",
		Match:      RuleMatch{Path: "/v1/chat/completions"},
		SetHeaders: map[string]string{"X-Rule": "gateway"},
	})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = r.Header.Get("X-Rule")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()
	gw := startGateway(t, cfg)
	defer gw.Close()

	req, err := http.NewRequest(http.MethodPost, gatewayTarget(gw, up, "/v1/chat/completions"), strings.NewReader(`{"x":1}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Connection", "X-Rule")
	req.Header.Set("X-Rule", "client")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	mu.Lock()
	defer mu.Unlock()
	if got != "gateway" {
		t.Errorf("upstream X-Rule = %q, want gateway (Connection token must not delete injected rule header)", got)
	}
}
func TestE2E_RewriteNoMatchLeavesBodyUntouched(t *testing.T) {
	const sent = `{"watermark":true, "prompt":"cat"}`
	cfg := ruleConfig(RequestRule{
		Name:    "only-images",
		Match:   RuleMatch{Path: "/v1/images/generations"},
		SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")},
	})
	upstream, gotBody := captureBodyUpstream()

	status, _, _ := e2ePost(t, cfg, upstream, "/v1/embeddings", sent)

	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	if got := gotBody(); string(got) != sent {
		t.Errorf("body was rewritten without a matching rule: %q", got)
	}
}

func TestE2E_RewriteBodyTooLargeForwardsUnchanged(t *testing.T) {
	sent := strings.Repeat("x", 200)
	cfg := ruleConfig(RequestRule{
		Name:    "images",
		Match:   RuleMatch{Path: "/v1/images/generations"},
		SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")},
	})
	cfg.MaxBodyBytes = 64 // 小于请求体：命中规则也必须放弃注入、原样转发
	upstream, gotBody := captureBodyUpstream()

	status, _, _ := e2ePost(t, cfg, upstream, "/v1/images/generations", sent)

	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	got := gotBody()
	if string(got) != sent {
		t.Errorf("oversized body must be forwarded unchanged: got %d bytes, want %d", len(got), len(sent))
	}
}

func TestE2E_RewriteNonJSONBodyForwardsUnchanged(t *testing.T) {
	const sent = "not json"
	cfg := ruleConfig(RequestRule{
		Name:    "images",
		Match:   RuleMatch{Path: "/v1/images/generations"},
		SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")},
	})
	upstream, gotBody := captureBodyUpstream()

	status, _, _ := e2ePost(t, cfg, upstream, "/v1/images/generations", sent)

	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	if got := gotBody(); string(got) != sent {
		t.Errorf("non-JSON body must be forwarded unchanged: %q", got)
	}
}

func TestE2E_RewriteLaterRuleWins(t *testing.T) {
	cfg := ruleConfig(
		RequestRule{
			Name:    "first",
			Match:   RuleMatch{Path: "/v1/images/generations"},
			SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("false")},
		},
		RequestRule{
			Name:    "second",
			Match:   RuleMatch{Path: "/v1/images/generations"},
			SetBody: map[string]json.RawMessage{"watermark": json.RawMessage("true")},
		},
	)
	upstream, gotBody := captureBodyUpstream()

	status, _, _ := e2ePost(t, cfg, upstream, "/v1/images/generations", `{"prompt":"cat"}`)

	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	body := gotBody()
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("upstream body is not JSON: %v; %q", err, body)
	}
	if string(parsed["watermark"]) != "true" {
		t.Errorf("watermark = %q, want true (later rule wins)", parsed["watermark"])
	}
}

func TestE2E_ErrorCodes(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	t.Run("400 missing prefix", func(t *testing.T) {
		gw := startGateway(t, testConfig())
		defer gw.Close()
		resp, err := http.Get(gw.URL + "/v1/models")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Errorf("Content-Type = %q", ct)
		}
	})

	t.Run("405 retry path non-POST", func(t *testing.T) {
		gw := startGateway(t, testConfig())
		defer gw.Close()
		before := upstreamCalls.Load()
		resp, err := http.Get(gatewayTarget(gw, upstream, "/v1/chat/completions"))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405", resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != http.MethodPost {
			t.Errorf("Allow = %q, want POST", allow)
		}
		if got := upstreamCalls.Load(); got != before {
			t.Errorf("upstream called %d times, want %d", got, before)
		}
	})

	t.Run("400 http upstream rejected", func(t *testing.T) {
		cfg := testConfig()
		cfg.AllowHttp = false
		gw := startGateway(t, cfg)
		defer gw.Close()
		resp, err := http.Get(gw.URL + "/http://example.com/v1/models")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d", resp.StatusCode)
		}
		if !strings.Contains(string(body), "allowHttp: true") {
			t.Errorf("error must name allowHttp: %q", body)
		}
	})

	t.Run("403 whitelist", func(t *testing.T) {
		cfg := testConfig()
		cfg.AllowedUpstreamHosts = []string{"allowed.example.com:443"}
		gw := startGateway(t, cfg)
		defer gw.Close()
		resp, err := http.Get(gatewayTarget(gw, upstream, "/v1/models"))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("status = %d", resp.StatusCode)
		}
	})

	t.Run("413 body too large", func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxBodyBytes = 64
		// 100KB 远超 64 上限：验证网关先排空剩余 body 再回 413（客户端读到 413 而非连接重置）
		status, _, _ := e2ePost(t, cfg, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}, "/v1/chat/completions", strings.Repeat("x", 100<<10))
		if status != http.StatusRequestEntityTooLarge {
			t.Errorf("status = %d", status)
		}
	})
}

func TestE2E_HostHeaderCheck(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	gw := startGateway(t, testConfig())
	defer gw.Close()

	// 回环 Host（端口任意）应放行，请求正常走到上游
	for _, host := range []string{"127.0.0.1", "localhost", "[::1]", "localhost:18888", "127.0.0.1:1"} {
		req, _ := http.NewRequest(http.MethodGet, gatewayTarget(gw, upstream, "/v1/models"), nil)
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("host %q: %v", host, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("host %q: status = %d, want 200", host, resp.StatusCode)
		}
	}

	// 非回环 Host（rebinding 特征）→ 421，且必须命中精确匹配（localhost.evil.com ≠ localhost）
	for _, host := range []string{"evil.com", "evil.com:18888", "internal.attacker.net", "localhost.evil.com"} {
		req, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/models", nil)
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("host %q: %v", host, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusMisdirectedRequest {
			t.Errorf("host %q: status = %d, want 421", host, resp.StatusCode)
		}
		if !strings.Contains(string(body), "rebinding") {
			t.Errorf("host %q: body = %q, want rebinding hint", host, body)
		}
	}
}

func TestE2E_RequestURIPreservesDoubleSlash(t *testing.T) {
	// Go 客户端侧回归：确认 // 未被归一化、: 未被转义
	var mu sync.Mutex
	var seen string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	gw := startGateway(t, testConfig())
	defer gw.Close()
	resp, err := http.Get(gatewayTarget(gw, upstream, "/v1/models"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gateway returned %d — double slash may have been normalized", resp.StatusCode)
	}
	mu.Lock()
	got := seen
	mu.Unlock()
	if got != "/v1/models" {
		t.Errorf("upstream path = %q", got)
	}
}

// ---------------------------------------------------------------------------
// 本地控制台（/__control/）
// ---------------------------------------------------------------------------

func controlRequest(t *testing.T, method, url string, withHeader bool) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if withHeader {
		req.Header.Set("X-Control", "1")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestIsControlPath(t *testing.T) {
	cases := map[string]bool{
		"/__control":        true,
		"/__control/":       true,
		"/__control/status": true,
		"/__controlx":       false,
		"/v1/__control":     false,
		"":                  false,
	}
	for in, want := range cases {
		if got := isControlPath(in); got != want {
			t.Errorf("isControlPath(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestParseTail(t *testing.T) {
	cases := map[string]int{
		"":     100,
		"0":    100,
		"-5":   100,
		"abc":  100,
		"1":    1,
		"200":  logRingSize,
		"9999": logRingSize,
	}
	for in, want := range cases {
		if got := parseTail(in); got != want {
			t.Errorf("parseTail(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestLoggerRingBuffer(t *testing.T) {
	l := &Logger{level: LevelDebug}
	for i := 0; i < logRingSize+10; i++ {
		l.record("n" + strconv.Itoa(i))
	}
	lines := l.tail(logRingSize + 100)
	if len(lines) != logRingSize {
		t.Fatalf("tail length = %d, want %d", len(lines), logRingSize)
	}
	if !strings.Contains(lines[0], "n10") {
		t.Errorf("oldest retained line = %q, want n10", lines[0])
	}
	if !strings.HasSuffix(lines[len(lines)-1], "n"+strconv.Itoa(logRingSize+9)) {
		t.Errorf("newest line = %q", lines[len(lines)-1])
	}
	if b, err := json.Marshal(l.tail(0)); err != nil || string(b) != "[]" {
		t.Errorf("tail(0) JSON = %s, %v; want []", b, err)
	}
}

func TestRedactedURLString(t *testing.T) {
	raw := "https://user:pass@example.com/v1/chat/completions?api_key=secret#frag"
	if got, want := redactedURLString(raw), "https://example.com/v1/chat/completions"; got != want {
		t.Errorf("redactedURLString = %q, want %q", got, want)
	}
}

func TestUpstreamFailureRedactsURL(t *testing.T) {
	var logs bytes.Buffer
	logger := &Logger{level: LevelDebug, out: log.New(&logs, "", 0)}
	w := httptest.NewRecorder()
	err := &url.Error{Op: "Post", URL: "https://user:pass@example.com/v1/chat?api_key=secret", Err: errors.New("boom")}
	writeUpstreamFailure(w, context.Background(), logger, "req-redact", err)
	if strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "user:pass") {
		t.Errorf("logs leaked URL credentials: %s", logs.String())
	}
	if strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "user:pass") {
		t.Errorf("response leaked URL credentials: %s", w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "https://example.com/v1/chat") {
		t.Errorf("sanitized URL missing useful context: %s", w.Body.String())
	}
}

func TestRetryLogsRedactURL(t *testing.T) {
	const secret = "sk-query-secret"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"code":"credit_balance_exhausted"}}`)
	}))
	defer up.Close()
	logger := &Logger{level: LevelInfo, out: log.New(io.Discard, "", 0)}
	resp, err := forwardWithRetry(context.Background(), up.URL+"/v1/chat/completions?api_key="+secret,
		[]byte(`{}`), http.Header{}, testConfig(), logger, "req-redact", newHTTPClient(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	logs := strings.Join(logger.tail(10), "\n")
	if strings.Contains(logs, secret) {
		t.Errorf("retry logs leaked query secret: %s", logs)
	}
	if !strings.Contains(logs, "/v1/chat/completions") {
		t.Errorf("retry logs lost upstream path: %s", logs)
	}
}

func TestWriteUpstreamFailureLogs(t *testing.T) {
	logger := &Logger{level: LevelDebug, out: log.New(io.Discard, "", 0)}
	w := httptest.NewRecorder()
	writeUpstreamFailure(w, context.Background(), logger, "req-log", errors.New("boom"))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", w.Code)
	}
	lines := logger.tail(10)
	if len(lines) != 1 || !strings.Contains(lines[0], "req-log") || !strings.Contains(lines[0], "boom") {
		t.Fatalf("failure not logged: %v", lines)
	}

	// 客户端已断（ctx canceled）时不写响应、不刷日志。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w2 := httptest.NewRecorder()
	writeUpstreamFailure(w2, ctx, logger, "req-canceled", errors.New("boom"))
	if w2.Code != http.StatusOK || w2.Body.Len() != 0 {
		t.Errorf("canceled ctx wrote response: status=%d body=%q", w2.Code, w2.Body.String())
	}
	if got := len(logger.tail(10)); got != 1 {
		t.Errorf("canceled ctx logged a line, total=%d", got)
	}
}

func TestLineFileKeepsLastLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.log")
	w, err := newLineFile(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := w.Write([]byte("line-" + strconv.Itoa(i) + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "line-2\nline-3\nline-4\n"
	if string(data) != want {
		t.Errorf("file = %q, want %q", data, want)
	}
}

func TestLineFilePreservesTailOnRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.log")
	w, err := newLineFile(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := w.Write([]byte("line-" + strconv.Itoa(i) + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	// 模拟重启：新实例读回旧文件，再写一行仍只保留最近 3 行。
	w2, err := newLineFile(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w2.Write([]byte("line-5\n")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "line-3\nline-4\nline-5\n"
	if string(data) != want {
		t.Errorf("file = %q, want %q", data, want)
	}
}

func TestLineFileTrimsOversizedFileOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.log")
	if err := os.WriteFile(path, []byte("a\nb\nc\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := newLineFile(path, 2); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "b\nc\n" {
		t.Errorf("file = %q, want trimmed tail", data)
	}
}

func TestLineFileFailsOnMissingParentDir(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "gateway.log")
	if _, err := newLineFile(path, 10); err == nil {
		t.Fatal("expected error when parent directory does not exist")
	}
}

func TestNewLoggerWritesFileAndRing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.log")
	l, err := newLogger(LevelInfo, path, 100)
	if err != nil {
		t.Fatal(err)
	}
	l.Info("hello-file")

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "hello-file") {
		t.Errorf("log file missing message: %q", b)
	}
	lines := l.tail(1)
	if len(lines) != 1 || !strings.Contains(lines[0], "hello-file") {
		t.Errorf("ring = %v", lines)
	}
}

func TestControlDisabledReturns404(t *testing.T) {
	gw := startControlGateway(t, testConfig(), testControl(false))
	defer gw.Close()

	resp := controlRequest(t, http.MethodGet, gw.URL+"/__control/status", true)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func TestControlRequiresHeader(t *testing.T) {
	ctl := testControl(true)
	gw := startControlGateway(t, testConfig(), ctl)
	defer gw.Close()

	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/__control/status"},
		{http.MethodGet, "/__control/logs"},
		{http.MethodPost, "/__control/shutdown"},
	} {
		resp := controlRequest(t, tc.method, gw.URL+tc.path, false)
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s %s without X-Control: status = %d, want 403", tc.method, tc.path, resp.StatusCode)
		}
		resp.Body.Close()
	}
	select {
	case <-ctl.done:
		t.Fatal("shutdown triggered by a request without X-Control header")
	default:
	}
}

func TestControlPageServed(t *testing.T) {
	gw := startControlGateway(t, testConfig(), testControl(true))
	defer gw.Close()

	resp := controlRequest(t, http.MethodGet, gw.URL+"/__control/", false)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q", ct)
	}
	if got := resp.Header.Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("X-Frame-Options = %q, want DENY", got)
	}
	if got := resp.Header.Get("Content-Security-Policy"); !strings.Contains(got, "frame-ancestors 'none'") {
		t.Errorf("Content-Security-Policy = %q, want frame-ancestors 'none'", got)
	}
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{"llm-gateway", "X-Control", "/__control/shutdown"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("page does not contain %q", want)
		}
	}
}

func TestControlStatus(t *testing.T) {
	cfg := testConfig()
	ctl := testControl(true)
	gw := startControlGateway(t, cfg, ctl)
	defer gw.Close()

	// 普通请求（缺上游前缀，400）会计入 requests；控制请求本身不计。
	resp := controlRequest(t, http.MethodGet, gw.URL+"/v1/models", false)
	resp.Body.Close()

	resp = controlRequest(t, http.MethodGet, gw.URL+"/__control/status", true)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var got struct {
		Version       string `json:"version"`
		PID           int    `json:"pid"`
		UptimeSeconds int64  `json:"uptimeSeconds"`
		Listen        string `json:"listen"`
		ConfigPath    string `json:"configPath"`
		LogLevel      string `json:"logLevel"`
		Requests      int64  `json:"requests"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Version != version {
		t.Errorf("version = %q, want %q", got.Version, version)
	}
	if got.Requests != 1 {
		t.Errorf("requests = %d, want 1", got.Requests)
	}
	if got.Listen != cfg.Listen || got.ConfigPath != "config.json" || got.PID != os.Getpid() {
		t.Errorf("unexpected status: %+v", got)
	}
	if got.UptimeSeconds < 0 {
		t.Errorf("uptimeSeconds = %d", got.UptimeSeconds)
	}
}

func TestControlLogsTail(t *testing.T) {
	ctl := testControl(true)
	ctl.logger = &Logger{level: LevelDebug}
	gw := startControlGateway(t, testConfig(), ctl)
	defer gw.Close()

	for i := 0; i < 5; i++ {
		ctl.logger.Info("line-%d", i)
	}

	resp := controlRequest(t, http.MethodGet, gw.URL+"/__control/logs?tail=2", true)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var got struct {
		Lines []string `json:"lines"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Lines) != 2 {
		t.Fatalf("lines = %d, want 2", len(got.Lines))
	}
	if !strings.Contains(got.Lines[0], "line-3") || !strings.Contains(got.Lines[1], "line-4") {
		t.Errorf("lines = %q", got.Lines)
	}
}

func TestControlShutdown(t *testing.T) {
	ctl := testControl(true)
	gw := startControlGateway(t, testConfig(), ctl)
	defer gw.Close()

	resp := controlRequest(t, http.MethodPost, gw.URL+"/__control/shutdown", true)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	select {
	case <-ctl.done:
	case <-time.After(time.Second):
		t.Fatal("done channel not closed after shutdown request")
	}

	// 重复请求不得 panic（sync.Once 保护 close）。
	resp = controlRequest(t, http.MethodPost, gw.URL+"/__control/shutdown", true)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("second shutdown status = %d, want 202", resp.StatusCode)
	}
}

func TestControlMethodNotAllowed(t *testing.T) {
	gw := startControlGateway(t, testConfig(), testControl(true))
	defer gw.Close()

	resp := controlRequest(t, http.MethodPost, gw.URL+"/__control/status", true)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); allow != http.MethodGet {
		t.Errorf("Allow = %q, want GET", allow)
	}
}

func TestControlUnknownEndpoint(t *testing.T) {
	gw := startControlGateway(t, testConfig(), testControl(true))
	defer gw.Close()

	resp := controlRequest(t, http.MethodGet, gw.URL+"/__control/nope", true)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}
