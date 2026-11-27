package xxl

import (
	"testing"
	"time"
)

func TestNormalizeAdminAddresses(t *testing.T) {
	got := normalizeAdminAddresses([]string{
		"http://a:8080",
		"http://b:8080/,",
		"http://c:8080/api",
		"http://a:8080",
		"  ",
	})
	want := []string{
		"http://a:8080/api",
		"http://b:8080/api",
		"http://c:8080/api",
	}
	if len(got) != len(want) {
		t.Fatalf("normalize mismatch: got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("normalize[%d] mismatch: got %s want %s", i, got[i], want[i])
		}
	}
}

func TestOptionsDefaults(t *testing.T) {
	o := newOptions()
	if o.ExecutorPort != DefaultExecutorPort {
		t.Fatalf("default port mismatch: %d", o.ExecutorPort)
	}
	if o.AppName != DefaultAppName {
		t.Fatalf("default appname mismatch: %s", o.AppName)
	}
	if o.Timeout != DefaultTimeout {
		t.Fatalf("default timeout mismatch: %v", o.Timeout)
	}
	if o.JobLogger == nil {
		t.Fatal("default job logger should be set")
	}
	if _, ok := o.JobLogger.(*consoleJobLogger); !ok {
		t.Fatalf("default job logger should be console implementation, got %T", o.JobLogger)
	}
	if o.CallbackDir == "" {
		t.Fatal("default callback dir should be set")
	}
}

func TestTimeoutClamped(t *testing.T) {
	if o := newOptions(Timeout(50 * time.Millisecond)); o.Timeout != DefaultTimeout {
		t.Fatalf("too small timeout should fall back to default, got %v", o.Timeout)
	}
	if o := newOptions(Timeout(30 * time.Second)); o.Timeout != DefaultTimeout {
		t.Fatalf("too large timeout should fall back to default, got %v", o.Timeout)
	}
	if o := newOptions(Timeout(5 * time.Second)); o.Timeout != 5*time.Second {
		t.Fatalf("valid timeout should be kept, got %v", o.Timeout)
	}
}
