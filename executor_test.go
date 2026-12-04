package xxl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------- 阻塞处理策略 ----------------------

// 单机串行（默认策略）：同 jobId 触发严格按序执行，并发度恒为 1，全部回调成功
func TestSerialExecution(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	var order []int64
	var running, maxRunning int32

	e.RegTask("serial", func(ctx context.Context, req *TriggerRequest) string {
		cur := atomic.AddInt32(&running, 1)
		for {
			old := atomic.LoadInt32(&maxRunning)
			if cur <= old || atomic.CompareAndSwapInt32(&maxRunning, old, cur) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		atomic.AddInt32(&running, -1)
		order = append(order, req.LogID) // 仅 worker 单线程调用
		return "ok"
	})

	for _, logID := range []int64{1, 2, 3} {
		res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "serial", LogID: logID})
		if res.Code != SuccessCode {
			t.Fatalf("serial trigger %d should be accepted, got %+v", logID, res)
		}
	}

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 3 })
	if maxRunning != 1 {
		t.Fatalf("serial execution must never overlap, maxRunning=%d", maxRunning)
	}
	if len(order) != 3 || order[0] != 1 || order[1] != 2 || order[2] != 3 {
		t.Fatalf("serial execution must keep trigger order, got %v", order)
	}
	for i := 0; i < 3; i++ {
		if c := admin.callbackAt(i); c.HandleCode != SuccessCode {
			t.Fatalf("callback %d should success, got %+v", i, c)
		}
	}
}

// 丢弃后续调度：忙碌时拒绝本次触发，空闲后放行
func TestDiscardLater(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	release := make(chan struct{})
	e.RegTask("discard", func(ctx context.Context, req *TriggerRequest) string {
		<-release
		return "ok"
	})

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "discard", LogID: 1}); res.Code != SuccessCode {
		t.Fatalf("first trigger should be accepted: %+v", res)
	}
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })

	res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "discard", LogID: 2, ExecutorBlockStrategy: BlockDiscardLater})
	if res.Code != FailureCode || !strings.Contains(res.Msg, BlockDiscardLater) {
		t.Fatalf("busy trigger should be discarded: %+v", res)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "discard", LogID: 3, ExecutorBlockStrategy: BlockDiscardLater}); res.Code != SuccessCode {
		t.Fatalf("idle trigger should be accepted: %+v", res)
	}
}

// 覆盖之前调度：终止运行中任务与排队触发，新触发立即执行
func TestCoverEarly(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	started := make(chan struct{}, 8)
	e.RegTask("cover", func(ctx context.Context, req *TriggerRequest) string {
		started <- struct{}{}
		<-ctx.Done() // 模拟长任务，依赖 ctx 终止
		return "should not success"
	})

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "cover", LogID: 1}); res.Code != SuccessCode {
		t.Fatalf("trigger 1 should be accepted: %+v", res)
	}
	<-started

	// 排队一个串行触发，验证 COVER_EARLY 一并终止排队任务
	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "cover", LogID: 2}); res.Code != SuccessCode {
		t.Fatalf("trigger 2 (serial queue) should be accepted: %+v", res)
	}

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "cover", LogID: 3, ExecutorBlockStrategy: BlockCoverEarly}); res.Code != SuccessCode {
		t.Fatalf("trigger 3 (cover early) should be accepted: %+v", res)
	}
	<-started // 新任务已开始执行

	// logId 1：运行中被终止；logId 2：排队中未执行被终止
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
	if c := admin.callbackAt(0); c.LogID != 1 || c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "COVER_EARLY") {
		t.Fatalf("logId 1 should be terminated by COVER_EARLY, got %+v", c)
	}
	if c := admin.callbackAt(1); c.LogID != 2 || c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "queued trigger discarded") {
		t.Fatalf("logId 2 should be discarded from queue, got %+v", c)
	}

	// 收尾：终止仍在运行的新任务
	e.stopAllThreads()
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 3 })
	if c := admin.callbackAt(2); c.LogID != 3 || c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "SHUTDOWN") {
		t.Fatalf("logId 3 should be terminated by shutdown, got %+v", c)
	}
}

// 触发去重：同一 logId 重复触发被拒绝；前序执行完成后同一 logId 可再次触发
func TestRepeatTrigger(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	release := make(chan struct{})
	e.RegTask("dup", func(ctx context.Context, req *TriggerRequest) string {
		<-release
		return "ok"
	})

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "dup", LogID: 42}); res.Code != SuccessCode {
		t.Fatalf("first trigger should be accepted: %+v", res)
	}
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })

	res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "dup", LogID: 42})
	if res.Code != FailureCode || !strings.Contains(res.Msg, "repeat trigger") {
		t.Fatalf("repeat logId should be rejected: %+v", res)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "dup", LogID: 42}); res.Code != SuccessCode {
		t.Fatalf("same logId should be allowed after previous finished: %+v", res)
	}
}

// 未注册的 handler 触发返回失败
func TestTriggerUnknownHandler(t *testing.T) {
	e := newTestExecutor(t)
	res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "nope", LogID: 1})
	if res.Code != FailureCode || !strings.Contains(res.Msg, "not found") {
		t.Fatalf("unknown handler should fail: %+v", res)
	}
}

// ---------------------- 执行保护 ----------------------

// 任务超时：按 executorTimeout 取消并回调失败
func TestTriggerTimeout(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("slow", func(ctx context.Context, req *TriggerRequest) string {
		<-ctx.Done()
		return "ok"
	})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "slow", LogID: 1, ExecutorTimeout: 1})

	start := time.Now()
	waitFor(t, 5*time.Second, func() bool { return admin.callbackCount() >= 1 })
	if c := admin.callbackAt(0); c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "TIMEOUT") {
		t.Fatalf("should callback timeout failure, got %+v", c)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("timeout callback too late: %v", elapsed)
	}
}

// panic 兜底：任务 panic 转为失败回调，且不影响后续调度
func TestTaskPanicRecovered(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("panic", func(ctx context.Context, req *TriggerRequest) string {
		if req.LogID == 1 {
			panic("boom")
		}
		return "ok"
	})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "panic", LogID: 1})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "panic", LogID: 2})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
	if c := admin.callbackAt(0); c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "boom") {
		t.Fatalf("panic should callback failure, got %+v", c)
	}
	if c := admin.callbackAt(1); c.HandleCode != SuccessCode {
		t.Fatalf("next task should still success, got %+v", c)
	}
}

// 任务线程空闲回收：一次性任务执行完毕后线程自动退出，不泄漏 goroutine
func TestJobThreadIdleRecycle(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL), JobThreadIdleTime(50*time.Millisecond))

	e.RegTask("idle", func(ctx context.Context, req *TriggerRequest) string { return "ok" })
	e.dispatchTrigger(&TriggerRequest{JobID: 5, ExecutorHandler: "idle", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, 3*time.Second, func() bool {
		e.threadsMu.Lock()
		defer e.threadsMu.Unlock()
		return len(e.threads) == 0
	})
}

// ---------------------- 入站 Endpoint ----------------------

// kill 接口：终止运行中任务并回调失败
func TestKillEndpoint(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("killme", func(ctx context.Context, req *TriggerRequest) string {
		<-ctx.Done()
		return "canceled"
	})
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 7, ExecutorHandler: "killme", LogID: 1}); res.Code != SuccessCode {
		t.Fatalf("trigger should be accepted: %+v", res)
	}
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })

	httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/kill", strings.NewReader(`{"jobId":7}`))
	httpReq.Header.Set(HeaderAccessToken, "test-token")
	httpReq.Header.Set(HeaderAppname, "test-app")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	if c := admin.callbackAt(0); c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "KILL") {
		t.Fatalf("killed task should callback failure, got %+v", c)
	}
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })
}

// idleBeat：忙碌返回失败、空闲返回成功
func TestIdleBeatEndpoint(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	release := make(chan struct{})
	e.RegTask("idle", func(ctx context.Context, req *TriggerRequest) string {
		<-release
		return "ok"
	})
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	post := func(path, body string) *Response {
		httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		httpReq.Header.Set(HeaderAccessToken, "test-token")
		httpReq.Header.Set(HeaderAppname, "test-app")
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var res Response
		_ = json.NewDecoder(resp.Body).Decode(&res)
		return &res
	}

	if res := post("/idleBeat", `{"jobId":1}`); res.Code != SuccessCode {
		t.Fatalf("idle job should not busy: %+v", res)
	}
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "idle", LogID: 1})
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })

	if res := post("/idleBeat", `{"jobId":1}`); res.Code != FailureCode {
		t.Fatalf("running job should be busy: %+v", res)
	}
	close(release)
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })

	if res := post("/idleBeat", `{"jobId":1}`); res.Code != SuccessCode {
		t.Fatalf("finished job should not busy: %+v", res)
	}
}

// beat 接口
func TestBeatEndpoint(t *testing.T) {
	e := newTestExecutor(t)
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/beat", nil)
	httpReq.Header.Set(HeaderAccessToken, "test-token")
	httpReq.Header.Set(HeaderAppname, "test-app")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), `"code":200`) {
		t.Fatalf("beat should success, got %s", body)
	}
}

// 鉴权：token/appname 不匹配或缺失均拒绝；未配置 token 时跳过校验
func TestCheckAuth(t *testing.T) {
	e := newTestExecutor(t)
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	post := func(headers map[string]string) string {
		httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/beat", nil)
		for k, v := range headers {
			httpReq.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return string(body)
	}

	if body := post(map[string]string{HeaderAccessToken: "test-token", HeaderAppname: "test-app"}); !strings.Contains(body, `"code":200`) {
		t.Fatalf("valid auth should pass: %s", body)
	}
	if body := post(map[string]string{HeaderAccessToken: "wrong", HeaderAppname: "test-app"}); !strings.Contains(body, `"code":500`) {
		t.Fatalf("wrong token should be rejected: %s", body)
	}
	// 3.5.0 双 Header 语义：缺失 appname 同样拒绝
	if body := post(map[string]string{HeaderAccessToken: "test-token"}); !strings.Contains(body, `"code":500`) {
		t.Fatalf("missing appname should be rejected: %s", body)
	}

	// 未配置 token 的执行器跳过鉴权
	e2 := NewExecutor(AppName("a"), ExecutorIP("127.0.0.1"), CallbackDir(t.TempDir()), WithJobLogger(silentJobLogger{}))
	srv2 := httptest.NewServer(e2.routes())
	t.Cleanup(srv2.Close)
	resp, _ := http.Post(srv2.URL+"/beat", "application/json", nil)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"code":200`) {
		t.Fatalf("no token configured should skip auth: %s", body)
	}
}

// /trigger 接口：完整 HTTP 触发链路
func TestTriggerEndpoint(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("http", func(ctx context.Context, req *TriggerRequest) string {
		return "params:" + req.ExecutorParams
	})
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/trigger",
		strings.NewReader(`{"jobId":1,"executorHandler":"http","executorParams":"hello","logId":9,"logDateTime":1700000000000}`))
	httpReq.Header.Set(HeaderAccessToken, "test-token")
	httpReq.Header.Set(HeaderAppname, "test-app")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"code":200`) {
		t.Fatalf("trigger should success, got %s", body)
	}

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	if c := admin.callbackAt(0); c.HandleCode != SuccessCode || !strings.Contains(c.HandleMsg, "params:hello") {
		t.Fatalf("callback mismatch, got %+v", c)
	}
}

// ---------------------- 注册心跳与优雅停机 ----------------------

// 注册心跳：启动即注册，停机摘除后心跳停止
func TestRegistryHeartbeat(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		RegistryInterval(20*time.Millisecond),
		ExecutorPort(0),
	)

	if err := e.start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return admin.registryCount() >= 1 })

	e.Stop() // 停机 → 摘除注册
	waitFor(t, 2*time.Second, func() bool { return admin.removeCount() >= 1 })

	n := admin.registryCount()
	time.Sleep(100 * time.Millisecond) // 覆盖多个心跳周期
	if admin.registryCount() != n {
		t.Fatalf("registry should stop after shutdown: before=%d after=%d", n, admin.registryCount())
	}
}

// 优雅停机：宽限期内运行中任务自然完成并正常回调成功
func TestGracefulShutdown(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("graceful", func(ctx context.Context, req *TriggerRequest) string {
		time.Sleep(200 * time.Millisecond)
		return "done"
	})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "graceful", LogID: 1})

	e.Stop()

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	if c := admin.callbackAt(0); c.HandleCode != SuccessCode || c.HandleMsg != "done" {
		t.Fatalf("task should finish naturally during graceful shutdown, got %+v", c)
	}
}

// 优雅停机幂等：多次 Stop 不 panic、不重复摘除
func TestStopIdempotent(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL), ExecutorPort(0))

	if err := e.start(); err != nil {
		t.Fatal(err)
	}
	e.Stop()
	e.Stop()
	e.Stop()

	waitFor(t, 2*time.Second, func() bool { return admin.removeCount() >= 1 })
	time.Sleep(100 * time.Millisecond)
	if admin.removeCount() != 1 {
		t.Fatalf("registry remove should be called once, got %d", admin.removeCount())
	}
}

// ---------------------- 复审回归补充 ----------------------

// 调度中心修改 JobHandler 后，同一 jobId 应重建线程执行新任务（对齐 Java change jobhandler）
func TestHandlerChangeRecreatesThread(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	started := make(chan struct{}, 4)
	e.RegTask("taskA", func(ctx context.Context, req *TriggerRequest) string {
		started <- struct{}{}
		<-ctx.Done()
		return "a"
	})
	e.RegTask("taskB", func(ctx context.Context, req *TriggerRequest) string {
		return "b-result"
	})

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "taskA", LogID: 1}); res.Code != SuccessCode {
		t.Fatalf("trigger A should be accepted: %+v", res)
	}
	<-started
	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "taskB", LogID: 2}); res.Code != SuccessCode {
		t.Fatalf("trigger B should be accepted: %+v", res)
	}

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
	results := map[int64]CallbackData{}
	for i := 0; i < admin.callbackCount(); i++ {
		c := admin.callbackAt(i)
		results[c.LogID] = c
	}
	if c := results[1]; c.HandleCode != FailureCode || !strings.Contains(c.HandleMsg, "HANDLER_CHANGED") {
		t.Fatalf("old handler A should be terminated by handler change, got %+v", c)
	}
	if c := results[2]; c.HandleCode != SuccessCode || c.HandleMsg != "b-result" {
		t.Fatalf("new handler B should run, got %+v", c)
	}
}

// 空闲线程同样感知 handler 变更
func TestHandlerChangeOnIdleThread(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	e.RegTask("old", func(ctx context.Context, req *TriggerRequest) string { return "old-result" })
	e.RegTask("new", func(ctx context.Context, req *TriggerRequest) string { return "new-result" })

	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "old", LogID: 1})
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })

	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "new", LogID: 2})
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
	if c := admin.callbackAt(1); c.HandleCode != SuccessCode || c.HandleMsg != "new-result" {
		t.Fatalf("idle thread should switch to new handler, got %+v", c)
	}
}

// 手动触发（logId=0）不做去重，重复触发可排队执行
func TestManualTriggerNoDedup(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	release := make(chan struct{})
	e.RegTask("manual", func(ctx context.Context, req *TriggerRequest) string {
		<-release
		return "ok"
	})

	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "manual"}); res.Code != SuccessCode {
		t.Fatalf("first manual trigger should be accepted: %+v", res)
	}
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })
	if res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "manual"}); res.Code != SuccessCode {
		t.Fatalf("second manual trigger (logId=0) should be queued: %+v", res)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
}

// 非 POST 请求被拒绝（对齐 3.5.0 EmbedServer 方法校验）
func TestMethodNotAllowed(t *testing.T) {
	e := newTestExecutor(t)
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/beat")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), `"code":500`) {
		t.Fatalf("GET should be rejected, got %s", body)
	}
}

// 入队成功时打印队列占用（jobId + len/cap）
func TestTriggerQueueUsageLogged(t *testing.T) {
	var buf bytes.Buffer
	runtimeLogger.SetOutput(&buf)
	defer runtimeLogger.SetOutput(io.Discard)

	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	release := make(chan struct{})
	e.RegTask("qlog", func(ctx context.Context, req *TriggerRequest) string {
		<-release
		return "ok"
	})

	// 第一个任务阻塞运行中，第二个触发必然排队 → queue=1/64 可确定断言
	e.dispatchTrigger(&TriggerRequest{JobID: 7, ExecutorHandler: "qlog", LogID: 1})
	waitFor(t, time.Second, func() bool { return e.busyCount() > 0 })
	e.dispatchTrigger(&TriggerRequest{JobID: 7, ExecutorHandler: "qlog", LogID: 2})
	waitFor(t, time.Second, func() bool {
		return strings.Contains(buf.String(), "trigger queued, jobId=7 queue=1/64")
	})

	close(release)
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
}

// 无运行中/排队任务时，kill 返回失败：避免调度中心把已成功的日志改写为"人为操作，主动终止"
func TestKillIdleTaskReturnsFailure(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))
	e.RegTask("done", func(ctx context.Context, req *TriggerRequest) string { return "ok" })
	srv := httptest.NewServer(e.routes())
	t.Cleanup(srv.Close)

	e.dispatchTrigger(&TriggerRequest{JobID: 8, ExecutorHandler: "done", LogID: 1})
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	waitFor(t, time.Second, func() bool { return e.busyCount() == 0 })

	post := func(jobID int64) *Response {
		httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/kill",
			strings.NewReader(`{"jobId":`+fmtInt(jobID)+`}`))
		httpReq.Header.Set(HeaderAccessToken, "test-token")
		httpReq.Header.Set(HeaderAppname, "test-app")
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var res Response
		_ = json.NewDecoder(resp.Body).Decode(&res)
		return &res
	}

	// 任务已经执行完（线程空闲）：拒绝终止，日志保持成功
	if res := post(8); res.Code != FailureCode || !strings.Contains(res.Msg, "not running") {
		t.Fatalf("kill idle task should fail: %+v", res)
	}
	// 不存在的 jobId：同样失败
	if res := post(404); res.Code != FailureCode {
		t.Fatalf("kill unknown job should fail: %+v", res)
	}
	// 拒绝终止不应产生额外回调
	if n := admin.callbackCount(); n != 1 {
		t.Fatalf("idle kill should not produce callbacks, got %d", n)
	}
}
