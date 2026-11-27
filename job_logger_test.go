package xxl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ---------------------- 内置实现 ----------------------

// 控制台实现：带 jobId/logId/handler，Info/Error 分别输出
func TestConsoleJobLogger(t *testing.T) {
	var buf bytes.Buffer
	l := &consoleJobLogger{infoOut: &buf, errOut: &buf}
	ctx := withJobMeta(context.Background(), JobMeta{JobID: 1, LogID: 2, Handler: "demo"})

	l.Info(ctx, "hello %s", "x")
	l.Error(ctx, "boom")

	out := buf.String()
	for _, want := range []string{
		"[XXL-JOB][INFO][jobId=1][logId=2][demo] hello x",
		"[XXL-JOB][ERROR][jobId=1][logId=2][demo] boom",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("console output missing %q, got:\n%s", want, out)
		}
	}
}

// 文件实现：写文件 + 自带查询能力
func TestFileJobLoggerWriteAndQuery(t *testing.T) {
	dir := t.TempDir()
	l := newFileJobLogger(dir, 30)
	now := time.Now()
	ctx := withJobMeta(context.Background(), JobMeta{
		JobID: 1, LogID: 7, LogDateTime: now.UnixMilli(), Handler: "h",
	})

	l.Info(ctx, "a %s", "b")
	l.Error(ctx, "err")

	res := l.query(&LogRequest{LogID: 7, LogDateTime: now.UnixMilli(), FromLineNum: 1})
	if res.Code != SuccessCode {
		t.Fatalf("query should success: %+v", res)
	}
	if res.Data.ToLineNum != 2 || res.Data.LogContent != "a b\nerr\n" || !res.Data.IsEnd {
		t.Fatalf("query content mismatch: %+v", res.Data)
	}

	tail := l.query(&LogRequest{LogID: 7, LogDateTime: now.UnixMilli(), FromLineNum: 2})
	if tail.Data.LogContent != "err\n" {
		t.Fatalf("scroll query mismatch: %+v", tail.Data)
	}

	missing := l.query(&LogRequest{LogID: 404, LogDateTime: now.UnixMilli(), FromLineNum: 1})
	if missing.Data.ToLineNum != 0 || missing.Data.LogContent != "" || !missing.Data.IsEnd {
		t.Fatalf("missing log should be empty: %+v", missing.Data)
	}

	// 文件目录结构校验
	path := filepath.Join(dir, now.Format("2006-01-02"), "7.log")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("job log file should exist at %s: %v", path, err)
	}
}

// 文件+控制台实现：文件与控制台同时输出
func TestFileAndConsoleJobLogger(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer
	l := newFileLogger(dir, 30)
	l.console = &consoleJobLogger{infoOut: &buf, errOut: &buf}

	now := time.Now()
	ctx := withJobMeta(context.Background(), JobMeta{JobID: 3, LogID: 9, LogDateTime: now.UnixMilli(), Handler: "h"})
	l.Info(ctx, "both %s", "output")

	if data, err := os.ReadFile(filepath.Join(dir, now.Format("2006-01-02"), "9.log")); err != nil || !strings.Contains(string(data), "both output") {
		t.Fatalf("file output missing: err=%v data=%q", err, string(data))
	}
	if !strings.Contains(buf.String(), "[jobId=3][logId=9][h] both output") {
		t.Fatalf("console output missing: %q", buf.String())
	}
}

// 过期日志清理：删除超过保留天数的日期目录，保留近期目录
func TestFileJobLoggerCleanup(t *testing.T) {
	dir := t.TempDir()
	l := newFileJobLogger(dir, 1)

	old := time.Now().AddDate(0, 0, -3).Format("2006-01-02")
	recent := time.Now().Format("2006-01-02")
	if err := os.MkdirAll(filepath.Join(dir, old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, recent), 0o755); err != nil {
		t.Fatal(err)
	}

	l.cleanup()

	if _, err := os.Stat(filepath.Join(dir, old)); !os.IsNotExist(err) {
		t.Fatalf("expired dir should be removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, recent)); err != nil {
		t.Fatalf("recent dir should be kept, err=%v", err)
	}
}

// ---------------------- ctx 元信息 / 业务日志 ----------------------

// 任务元信息注入 ctx，业务函数可取到
func TestJobMetaFromContext(t *testing.T) {
	var mu = make(chan JobMeta, 1)
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("meta", func(ctx context.Context, req *TriggerRequest) string {
		meta, ok := JobMetaFromContext(ctx)
		if !ok {
			return "meta missing"
		}
		mu <- meta
		return "ok"
	})
	e.dispatchTrigger(&TriggerRequest{
		JobID: 9, ExecutorHandler: "meta", LogID: 10,
		LogDateTime: 1700000000000, BroadcastIndex: 1, BroadcastTotal: 3,
	})

	var meta JobMeta
	select {
	case meta = <-mu:
	case <-time.After(3 * time.Second):
		t.Fatal("job meta not received")
	}
	if meta.JobID != 9 || meta.LogID != 10 || meta.Handler != "meta" ||
		meta.LogDateTime != 1700000000000 || meta.BroadcastIndex != 1 || meta.BroadcastTotal != 3 {
		t.Fatalf("job meta mismatch: %+v", meta)
	}
}

// JobLog 在非任务 ctx 下为 no-op（不 panic）
func TestJobLogOutsideTaskIsNoop(t *testing.T) {
	JobLog(context.Background(), "should be noop")
	jobLogError(context.Background(), "should be noop")
}

// ---------------------- Tracer 覆盖范围 ----------------------

// WithTracer 包住整次执行：框架行与业务行均携带 tracer 注入的 ctx 标记
func TestTracerCoversFrameworkAndBusinessLines(t *testing.T) {
	admin := newAdminRecorder(t)
	cl := &captureJobLogger{}
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithJobLogger(cl),
		WithTracer(func(ctx context.Context, meta JobMeta, next func(context.Context)) {
			ctx = context.WithValue(ctx, markerKey{}, true)
			next(ctx)
		}),
	)
	e.RegTask("traced", func(ctx context.Context, req *TriggerRequest) string {
		JobLog(ctx, "business line")
		return "ok"
	})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "traced", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })

	lines := cl.snapshot()
	if len(lines) < 5 {
		t.Fatalf("expected start/param/business/end/result lines, got %d: %+v", len(lines), lines)
	}
	if !cl.allHaveMarker() {
		t.Fatalf("all lines must share tracer ctx, got %+v", lines)
	}
	if !strings.Contains(lines[0].message, "job execute start") {
		t.Fatalf("first line should be framework start, got %+v", lines[0])
	}
	if !strings.Contains(lines[len(lines)-1].message, "handleCode=200") {
		t.Fatalf("last line should be framework result, got %+v", lines[len(lines)-1])
	}
}

// ---------------------- /log 读取优先级 ----------------------

// 未设置 SetLogHandler 时，内置文件实现自动提供查询
func TestLogEndpointUsesFileLogger(t *testing.T) {
	admin := newAdminRecorder(t)
	logDir := t.TempDir()
	e := newTestExecutor(t, AdminAddresses(admin.server.URL), WithJobLogger(newFileJobLogger(logDir, 30)))

	e.RegTask("logged", func(ctx context.Context, req *TriggerRequest) string {
		JobLog(ctx, "biz line %s", req.ExecutorParams)
		return "ok"
	})
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	now := time.Now()
	logID := now.UnixNano()
	e.dispatchTrigger(&TriggerRequest{
		JobID: 1, ExecutorHandler: "logged", LogID: logID,
		LogDateTime: now.UnixMilli(), ExecutorParams: "p1",
	})
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })

	post := func(body string) *LogResponse {
		httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/log", strings.NewReader(body))
		httpReq.Header.Set(HeaderAccessToken, "test-token")
		httpReq.Header.Set(HeaderAppname, "test-app")
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		var lr LogResponse
		if err := json.Unmarshal(data, &lr); err != nil {
			t.Fatalf("decode log response error: %v, body=%s", err, data)
		}
		return &lr
	}

	res := post(`{"logId":` + fmtInt(logID) + `,"logDateTime":` + fmtInt(now.UnixMilli()) + `,"fromLineNum":1}`)
	if res.Code != SuccessCode {
		t.Fatalf("log query should success: %+v", res)
	}
	mustContain := []string{"job execute start", "biz line p1", "job execute end", "handleCode=200"}
	for _, want := range mustContain {
		if !strings.Contains(res.Data.LogContent, want) {
			t.Fatalf("log content missing %q: %+v", want, res.Data)
		}
	}

	// 滚动加载：fromLineNum 指定起始行
	res2 := post(`{"logId":` + fmtInt(logID) + `,"logDateTime":` + fmtInt(now.UnixMilli()) + `,"fromLineNum":` + fmtInt(int64(res.Data.ToLineNum)) + `}`)
	if !strings.Contains(res2.Data.LogContent, "handleCode=200") {
		t.Fatalf("scroll query should return tail lines: %+v", res2.Data)
	}
}

// 控制台/自定义实现未设置 SetLogHandler 时，返回备注
func TestLogEndpointDefaultRemark(t *testing.T) {
	e := newTestExecutor(t) // 默认 silentJobLogger（非文件实现）
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/log",
		strings.NewReader(`{"logId":1,"logDateTime":1700000000000,"fromLineNum":1}`))
	httpReq.Header.Set(HeaderAccessToken, "test-token")
	httpReq.Header.Set(HeaderAppname, "test-app")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var lr LogResponse
	if err := json.Unmarshal(data, &lr); err != nil {
		t.Fatalf("decode log response error: %v, body=%s", err, data)
	}
	if !strings.Contains(lr.Data.LogContent, "log_id") {
		t.Fatalf("default remark should mention log_id, got %+v", lr.Data)
	}
	// 首行请求必须回显有效行号，否则 admin 前端会丢弃内容
	if lr.Data.FromLineNum != 1 || lr.Data.ToLineNum != 1 || !lr.Data.IsEnd {
		t.Fatalf("default remark line numbers invalid: %+v", lr.Data)
	}
}

// SetLogHandler 优先于内置文件查询
func TestSetLogHandlerOverride(t *testing.T) {
	logDir := t.TempDir()
	e := newTestExecutor(t, WithJobLogger(newFileJobLogger(logDir, 30)))
	e.SetLogHandler(func(req *LogRequest) *LogResponse {
		return &LogResponse{Code: SuccessCode, Data: LogData{
			FromLineNum: req.FromLineNum,
			ToLineNum:   1,
			LogContent:  "custom handler content",
			IsEnd:       true,
		}}
	})
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/log",
		strings.NewReader(`{"logId":1,"logDateTime":1700000000000,"fromLineNum":1}`))
	httpReq.Header.Set(HeaderAccessToken, "test-token")
	httpReq.Header.Set(HeaderAppname, "test-app")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(data), "custom handler content") {
		t.Fatalf("SetLogHandler should override built-in reader, got %s", data)
	}
}
