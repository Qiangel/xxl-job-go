package xxl

import (
	"context"
	"strings"
	"testing"
	"time"
)

// 安全默认：未配置 AccessToken 时拒绝启动；显式豁免后可启动
func TestStartRequiresAccessToken(t *testing.T) {
	e := NewExecutor(
		AppName("a"),
		ExecutorIP("127.0.0.1"),
		ExecutorPort(0),
		CallbackDir(t.TempDir()),
		WithJobLogger(silentJobLogger{}),
	)
	if err := e.start(); err == nil || !strings.Contains(err.Error(), "access token") {
		t.Fatalf("start without token should fail with access token error, got %v", err)
	}
	e.Stop()

	e2 := NewExecutor(
		AppName("a"),
		ExecutorIP("127.0.0.1"),
		ExecutorPort(0),
		CallbackDir(t.TempDir()),
		WithJobLogger(silentJobLogger{}),
		AllowInsecureNoToken(),
	)
	if err := e2.start(); err != nil {
		t.Fatalf("start with AllowInsecureNoToken should succeed, got %v", err)
	}
	e2.Stop()
}

// 回调备注超长自动截断（对齐 Java 端 50000 字符）
func TestHandleMsgTruncated(t *testing.T) {
	admin := newAdminRecorder(t)
	big := strings.Repeat("x", maxHandleMsgLen+1000)
	e := newTestExecutor(t,
		AdminAddresses(admin.server.URL),
		WithResultDecorator(func(ctx context.Context, r ResultInfo) string { return big }),
	)
	e.RegTask("big", func(ctx context.Context, req *TriggerRequest) string { return "ok" })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "big", LogID: 1})

	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
	c := admin.callbackAt(0)
	if len(c.HandleMsg) > maxHandleMsgLen+20 || !strings.HasSuffix(c.HandleMsg, "...(truncated)") {
		t.Fatalf("handle msg should be truncated to %d chars with suffix, got len=%d", maxHandleMsgLen, len(c.HandleMsg))
	}
}
