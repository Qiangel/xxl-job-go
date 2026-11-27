package xxl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestMain 静默执行器运行日志，保持测试输出干净
func TestMain(m *testing.M) {
	runtimeLogger.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// waitFor 在时限内轮询条件
func waitFor(t *testing.T, d time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met within deadline")
}

// silentJobLogger 测试用静默任务日志
type silentJobLogger struct{}

func (silentJobLogger) Info(context.Context, string, ...any)  {}
func (silentJobLogger) Error(context.Context, string, ...any) {}

// newTestExecutor 构造测试执行器：未启动 HTTP 与注册心跳，但已启动回调派发，
// 便于直接调用 dispatchTrigger 验证调度语义
func newTestExecutor(t *testing.T, opts ...Option) *Executor {
	t.Helper()
	base := []Option{
		AccessToken("test-token"),
		AppName("test-app"),
		ExecutorIP("127.0.0.1"),
		CallbackDir(t.TempDir()),
		WithJobLogger(silentJobLogger{}),
	}
	e := NewExecutor(append(base, opts...)...)
	e.startCallbacks()
	t.Cleanup(e.stopCallbacks)
	return e
}

// markerKey 测试用 ctx 标记，用于验证 tracer 覆盖范围
type markerKey struct{}

// capturedLine 捕获到的任务日志行
type capturedLine struct {
	level     string
	message   string
	hasMarker bool
}

// captureJobLogger 记录每一行任务日志及 ctx 标记
type captureJobLogger struct {
	mu    sync.Mutex
	lines []capturedLine
}

func (c *captureJobLogger) Info(ctx context.Context, format string, args ...any) {
	c.add(ctx, "INFO", fmt.Sprintf(format, args...))
}

func (c *captureJobLogger) Error(ctx context.Context, format string, args ...any) {
	c.add(ctx, "ERROR", fmt.Sprintf(format, args...))
}

func (c *captureJobLogger) add(ctx context.Context, level, msg string) {
	_, hasMarker := ctx.Value(markerKey{}).(bool)
	c.mu.Lock()
	c.lines = append(c.lines, capturedLine{level: level, message: msg, hasMarker: hasMarker})
	c.mu.Unlock()
}

func (c *captureJobLogger) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.lines)
}

func (c *captureJobLogger) snapshot() []capturedLine {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]capturedLine, len(c.lines))
	copy(out, c.lines)
	return out
}

func (c *captureJobLogger) allHaveMarker() bool {
	for _, line := range c.snapshot() {
		if !line.hasMarker {
			return false
		}
	}
	return true
}

// adminRecorder 调度中心模拟器：记录 registry/registryRemove/callback 请求，
// 并校验出站请求携带 3.5.0 双 Header
type adminRecorder struct {
	mu         sync.Mutex
	callbacks  []CallbackData
	registries int
	removes    int
	server     *httptest.Server
}

func newAdminRecorder(t *testing.T) *adminRecorder {
	t.Helper()
	r := &adminRecorder{}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/callback", func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get(HeaderAccessToken) != "test-token" || req.Header.Get(HeaderAppname) != "test-app" {
			w.Write([]byte(`{"code":500,"msg":"invalid token or appname"}`))
			return
		}
		var cr CallbackRequest
		_ = json.NewDecoder(req.Body).Decode(&cr)
		r.mu.Lock()
		r.callbacks = append(r.callbacks, cr.CallbackList...)
		r.mu.Unlock()
		w.Write([]byte(`{"code":200,"msg":null}`))
	})
	mux.HandleFunc("/api/registry", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.registries++
		r.mu.Unlock()
		w.Write([]byte(`{"code":200,"msg":null}`))
	})
	mux.HandleFunc("/api/registryRemove", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.removes++
		r.mu.Unlock()
		w.Write([]byte(`{"code":200,"msg":null}`))
	})
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *adminRecorder) callbackCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.callbacks)
}

func (r *adminRecorder) callbackAt(i int) CallbackData {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.callbacks[i]
}

func (r *adminRecorder) registryCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registries
}

func (r *adminRecorder) removeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removes
}

// fmtInt int64 转字符串（测试辅助）
func fmtInt(v int64) string {
	return strconv.FormatInt(v, 10)
}
