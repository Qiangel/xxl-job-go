package xxl

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// 异步回调送达 + 失败落盘 + 重启续传
func TestCallbackRetryPersistence(t *testing.T) {
	// 1. 指向一个已关闭的调度中心：回调失败落盘
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := dead.URL
	dead.Close()

	callbackDir := t.TempDir()
	e := newTestExecutor(t, AdminAddresses(deadURL), CallbackDir(callbackDir))
	e.RegTask("job", func(ctx context.Context, req *TriggerRequest) string { return "ok" })
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "job", LogID: 1})
	e.dispatchTrigger(&TriggerRequest{JobID: 1, ExecutorHandler: "job", LogID: 2})

	// 等待两次回调均已落盘（每条回调独立文件）
	waitFor(t, 5*time.Second, func() bool {
		entries, _ := os.ReadDir(callbackDir)
		return len(entries) >= 2
	})
	// 模拟进程停机：停止第一个执行器的回调派发，避免后续继续落盘
	e.stopCallbacks()

	// 2. 模拟重启：新执行器指向存活的调度中心，启动回调派发后立即补发落盘回调
	admin := newAdminRecorder(t)
	newTestExecutor(t, AdminAddresses(admin.server.URL), CallbackDir(callbackDir))

	// 等待补发完成（落盘文件被全部消费删除）后再校验送达数量
	waitFor(t, 3*time.Second, func() bool {
		entries, _ := os.ReadDir(callbackDir)
		return len(entries) == 0
	})
	if admin.callbackCount() < 2 {
		t.Fatalf("retry should deliver all persisted callbacks, got %d", admin.callbackCount())
	}
}

// 派发器未启动时回调直接落盘（不丢失、不阻塞）
func TestCallbackPersistWithoutDispatcher(t *testing.T) {
	callbackDir := t.TempDir()
	e := NewExecutor(
		AdminAddresses("http://127.0.0.1:1"), // 不可达地址
		AccessToken("test-token"),
		AppName("test-app"),
		ExecutorIP("127.0.0.1"),
		CallbackDir(callbackDir),
		WithJobLogger(silentJobLogger{}),
	)

	e.pushCallback(&CallbackData{LogID: 1, HandleCode: SuccessCode})

	entries, err := os.ReadDir(callbackDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("callback should persist when dispatcher not started: err=%v entries=%d", err, len(entries))
	}
}

// 多调度中心地址：第一个失败自动切换下一个
func TestMultiAdminFailover(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := dead.URL
	dead.Close()

	admin := newAdminRecorder(t)
	e := newTestExecutor(t, AdminAddresses(deadURL, admin.server.URL))

	e.pushCallback(&CallbackData{LogID: 1, LogDateTime: time.Now().UnixMilli(), HandleCode: SuccessCode})
	waitFor(t, 3*time.Second, func() bool { return admin.callbackCount() >= 1 })
}

// 派发器停止后回调落盘，等待下次启动续传
func TestCallbackPersistAfterDispatcherStop(t *testing.T) {
	callbackDir := t.TempDir()
	e := NewExecutor(
		AccessToken("test-token"),
		AppName("test-app"),
		ExecutorIP("127.0.0.1"),
		CallbackDir(callbackDir),
		WithJobLogger(silentJobLogger{}),
	)
	e.startCallbacks()
	e.stopCallbacks()
	e.pushCallback(&CallbackData{LogID: 2, HandleCode: SuccessCode})

	entries, err := os.ReadDir(callbackDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("callback after stop should persist: err=%v entries=%d", err, len(entries))
	}

	// 校验落盘路径确实是 CallbackDir（而非其他默认目录）
	if _, statErr := os.Stat(filepath.Join(callbackDir, entries[0].Name())); statErr != nil {
		t.Fatalf("persisted callback file missing: %v", statErr)
	}
}
