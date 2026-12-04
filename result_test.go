package xxl

import (
	"context"
	"strings"
	"testing"
	"time"
)

// 成功回调：装饰器生效，且任务日志 Result 行与回调备注一致
func TestResultDecoratorSuccess(t *testing.T) {
	admin := newAdminRecorder(t)
	cl := &captureJobLogger{}
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithJobLogger(cl),
		WithResultDecorator(func(ctx context.Context, r ResultInfo) string {
			return "[ok " + r.Elapsed.Round(time.Millisecond).String() + "] " + r.Msg
		}),
	)
	e.RegTask("ok", func(ctx context.Context, req *TriggerRequest) string { return "business-ok" })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "ok", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })

	c := admin.callbackAt(0)
	if c.HandleCode != SuccessCode {
		t.Fatalf("callback should success: %+v", c)
	}
	if !strings.Contains(c.HandleMsg, "[ok ") || !strings.Contains(c.HandleMsg, "business-ok") {
		t.Fatalf("callback msg should be decorated: %+v", c)
	}

	// 任务日志 Result 行与回调保持一致
	var resultLine string
	for _, line := range cl.snapshot() {
		if strings.Contains(line.message, "Result: handleCode=200") {
			resultLine = line.message
		}
	}
	if !strings.Contains(resultLine, "[ok ") {
		t.Fatalf("task log Result line should be decorated too, got %q", resultLine)
	}
}

// 业务 panic（失败回调）：装饰器同样生效
func TestResultDecoratorFailurePanic(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithResultDecorator(func(ctx context.Context, r ResultInfo) string {
			return "[FAIL] " + r.Msg
		}),
	)
	e.RegTask("fail", func(ctx context.Context, req *TriggerRequest) string { panic("boom") })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "fail", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	c := admin.callbackAt(0)
	if c.HandleCode != FailureCode {
		t.Fatalf("callback should fail: %+v", c)
	}
	if !strings.Contains(c.HandleMsg, "[FAIL]") || !strings.Contains(c.HandleMsg, "boom") {
		t.Fatalf("failure callback msg should be decorated: %+v", c)
	}
}

// 排队未执行即被终止（Executed=false）：装饰器可区分
func TestResultDecoratorQueueKilled(t *testing.T) {
	admin := newAdminRecorder(t)
	started := make(chan struct{}, 8)
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithResultDecorator(func(ctx context.Context, r ResultInfo) string {
			prefix := "[EXECUTED] "
			if !r.Executed {
				prefix = "[NOT-EXECUTED] "
			}
			return prefix + r.Msg
		}),
	)
	e.RegTask("q", func(ctx context.Context, req *TriggerRequest) string {
		started <- struct{}{}
		<-ctx.Done()
		return "canceled"
	})

	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "q", LogID: 1})
	<-started
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "q", LogID: 2}) // 排队中
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "q", LogID: 3, ExecutorBlockStrategy: BlockCoverEarly})
	<-started // 新任务已开始执行

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 2 })
	got := map[int64]CallbackData{}
	for i := 0; i < admin.callbackCount(); i++ {
		c := admin.callbackAt(i)
		got[c.LogID] = c
	}
	if c := got[1]; !strings.Contains(c.HandleMsg, "[EXECUTED]") || !strings.Contains(c.HandleMsg, "COVER_EARLY") {
		t.Fatalf("running killed callback should be decorated as executed: %+v", c)
	}
	if c := got[2]; !strings.Contains(c.HandleMsg, "[NOT-EXECUTED]") || !strings.Contains(c.HandleMsg, "queued trigger discarded") {
		t.Fatalf("queued killed callback should be decorated as not-executed: %+v", c)
	}

	// 收尾：终止仍在运行的新任务
	e.stopAllThreads()
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 3 })
	for i := 0; i < admin.callbackCount(); i++ {
		c := admin.callbackAt(i)
		if c.LogID == 3 {
			got[3] = c
		}
	}
	if c, ok := got[3]; !ok || !strings.Contains(c.HandleMsg, "[EXECUTED]") {
		t.Fatalf("cleanup killed callback should be decorated as executed: %+v", c)
	}
}

// 装饰器自身 panic：回退原始消息，回调不受影响
func TestResultDecoratorPanicFallback(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithResultDecorator(func(ctx context.Context, r ResultInfo) string {
			panic("decorator-boom")
		}),
	)
	e.RegTask("ok", func(ctx context.Context, req *TriggerRequest) string { return "original-msg" })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "ok", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	c := admin.callbackAt(0)
	if c.HandleCode != SuccessCode || c.HandleMsg != "original-msg" {
		t.Fatalf("decorator panic should fall back to original msg, got %+v", c)
	}
}
