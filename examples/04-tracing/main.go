// 04-tracing 链路追踪示例：WithTracer 包住"整次执行"，框架行与业务行共享同一 trace。
//
// 运行：go run ./examples/04-tracing
//
// 说明：本示例用标准库手工实现了一个最小"span"来演示钩子机制（保持零依赖）；
// 生产环境直接换成 OTel 即可：
//
//	xxl.WithTracer(func(ctx context.Context, meta xxl.JobMeta, next func(context.Context)) {
//		ctx, span := tracer.Start(ctx, "xxl-job/"+meta.Handler)
//		defer span.End()
//		next(ctx)
//	})
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	xxl "github.com/Qiangel/xxl-job-go"
)

// spanKey span 在 ctx 中的 key（非导出）
type spanKey struct{}

// span 最小 span 演示（生产环境用 OTel span）
type span struct {
	traceID string
	started time.Time
}

func main() {
	exec := xxl.NewExecutor(
		xxl.AdminAddresses(getEnv("XXL_ADMIN_ADDRESSES", "http://127.0.0.1:8080")),
		xxl.AccessToken(getEnv("XXL_ACCESS_TOKEN", "default_token")),
		xxl.AppName(getEnv("XXL_APP_NAME", "demo-executor")),
		xxl.ExecutorPort(getEnvInt("XXL_EXECUTOR_PORT", 9999)),
		// 链路追踪：包住"整次执行"（框架 start/end 行也在 span 内），
		// 业务行日志经 JobLog 使用 next 传入的 ctx，因此也携带同一 traceID
		xxl.WithTracer(func(ctx context.Context, meta xxl.JobMeta, next func(context.Context)) {
			sp := &span{traceID: newTraceID(), started: time.Now()}
			ctx = context.WithValue(ctx, spanKey{}, sp)
			xxl.JobLog(ctx, "trace 开始 traceID=%s handler=%s", sp.traceID, meta.Handler)
			next(ctx)
			xxl.JobLog(ctx, "trace 结束 traceID=%s 总耗时=%s", sp.traceID, time.Since(sp.started))
			// 生产环境：defer span.End()
		}),
	)

	// 中间件示例：把 traceID 追加到执行备注（调度中心「执行备注」列可见）
	exec.Use(func(next xxl.TaskFunc) xxl.TaskFunc {
		return func(ctx context.Context, req *xxl.TriggerRequest) string {
			msg := next(ctx, req)
			if sp := spanFromContext(ctx); sp != nil {
				msg += fmt.Sprintf("<br/>traceID: %s", sp.traceID)
			}
			return msg
		}
	})

	exec.RegTask("demoJob", func(ctx context.Context, req *xxl.TriggerRequest) string {
		if sp := spanFromContext(ctx); sp != nil {
			xxl.JobLog(ctx, "业务执行中，traceID=%s", sp.traceID)
		}
		time.Sleep(200 * time.Millisecond)
		return "demoJob 执行完成"
	})

	if err := exec.Run(); err != nil {
		log.Fatalf("执行器异常退出: %v", err)
	}
}

func spanFromContext(ctx context.Context) *span {
	sp, _ := ctx.Value(spanKey{}).(*span)
	return sp
}

// newTraceID 生成 16 位十六进制 trace id（生产环境用 OTel 的 TraceID）
func newTraceID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return def
}
