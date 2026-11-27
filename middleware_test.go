package xxl

import (
	"context"
	"strings"
	"testing"
	"time"
)

// 中间件执行顺序：先注册的在最外层
func TestMiddlewareChain(t *testing.T) {
	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(admin.server.URL))

	var order []string
	e.Use(func(next TaskFunc) TaskFunc {
		return func(ctx context.Context, req *TriggerRequest) string {
			order = append(order, "outer-in")
			msg := next(ctx, req)
			order = append(order, "outer-out")
			return msg
		}
	})
	e.Use(func(next TaskFunc) TaskFunc {
		return func(ctx context.Context, req *TriggerRequest) string {
			order = append(order, "inner-in")
			return next(ctx, req) + "+inner"
		}
	})
	e.RegTask("m", func(ctx context.Context, req *TriggerRequest) string { return "core" })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "m", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })

	want := []string{"outer-in", "inner-in", "outer-out"}
	if len(order) != len(want) {
		t.Fatalf("middleware order mismatch: got %v want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("middleware order[%d] mismatch: got %v", i, order)
		}
	}
	if c := admin.callbackAt(0); !strings.Contains(c.HandleMsg, "core+inner") {
		t.Fatalf("middleware should wrap return message, got %+v", c)
	}
}

// 同名任务重复注册被忽略
func TestRegTaskDuplicate(t *testing.T) {
	e := newTestExecutor(t)
	e.RegTask("dup", func(ctx context.Context, req *TriggerRequest) string { return "first" })
	e.RegTask("dup", func(ctx context.Context, req *TriggerRequest) string { return "second" })

	res := e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "dup", LogID: 1})
	if res.Code != SuccessCode {
		t.Fatalf("dispatch should success: %+v", res)
	}
}
