// 03-custom-logger 自定义任务日志实现 + 执行备注装饰器。
//
// 运行：go run ./examples/03-custom-logger
//
// 要点：
//  1. 实现 xxl.JobLogger 接口（Info/Error 两个方法），任务元信息从 ctx 取
//  2. 内置 NewFileAndConsoleJobLogger 也是同等用法，可直接注册
//  3. WithResultDecorator 统一加工执行备注（成功/失败/超时/终止均生效）
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	xxl "github.com/Qiangel/xxl-job-go"
)

func main() {
	exec := xxl.NewExecutor(
		xxl.AdminAddresses(getEnv("XXL_ADMIN_ADDRESSES", "http://127.0.0.1:8080")),
		xxl.AccessToken(getEnv("XXL_ACCESS_TOKEN", "default_token")),
		xxl.AppName(getEnv("XXL_APP_NAME", "demo-executor")),
		xxl.ExecutorPort(getEnvInt("XXL_EXECUTOR_PORT", 9999)),
		// ① 自定义任务日志：换成你自己的实现（写 ELK/数据库等），接口只有 Info/Error
		xxl.WithJobLogger(&myJobLogger{}),
		// ② 执行备注装饰器：统一加工调度中心「执行备注」与任务日志 Result 行
		xxl.WithResultDecorator(func(ctx context.Context, r xxl.ResultInfo) string {
			title := "执行成功"
			if r.Code != xxl.SuccessCode {
				title = "执行失败"
			}
			if !r.Executed { // 排队中被终止，未真正执行
				return fmt.Sprintf("<br/>【%s】未执行<br/>%s", title, r.Msg)
			}
			return fmt.Sprintf("<br/>【%s】耗时: %s<br/>%s",
				title, r.Elapsed.Round(time.Millisecond), r.Msg)
		}),
	)

	exec.RegTask("demoJob", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "demoJob running, param: %s", req.ExecutorParams)
		time.Sleep(200 * time.Millisecond)
		return "demoJob finished"
	})

	// 内置"文件+控制台"实现的等价注册方式（按需二选一）：
	//   xxl.WithJobLogger(xxl.NewFileAndConsoleJobLogger("./logs", 30))

	if err := exec.Run(); err != nil {
		log.Fatalf("执行器异常退出: %v", err)
	}
}

// myJobLogger 自定义任务日志实现：带时间戳与任务元信息，输出到标准输出。
// 生产中可在这里对接 zap/logrus/ELK 上报——元信息从 ctx 的 JobMeta 获取。
type myJobLogger struct{}

func (l *myJobLogger) Info(ctx context.Context, format string, args ...any) {
	l.write("INFO ", ctx, format, args...)
}

func (l *myJobLogger) Error(ctx context.Context, format string, args ...any) {
	l.write("ERROR", ctx, format, args...)
}

func (l *myJobLogger) write(level string, ctx context.Context, format string, args ...any) {
	meta, _ := xxl.JobMetaFromContext(ctx)
	fmt.Fprintf(os.Stdout, "%s [%s][jobId=%d][logId=%d][%s] %s\n",
		time.Now().Format("15:04:05.000"), level, meta.JobID, meta.LogID, meta.Handler,
		fmt.Sprintf(format, args...))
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
