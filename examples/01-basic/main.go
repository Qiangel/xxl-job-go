// 01-basic 最小可用示例：注册一个任务并启动执行器。
//
// 运行：go run ./examples/01-basic
//
// 调度中心配置：
//  1. 执行器管理 → 新增执行器：AppName=demo-executor，AccessToken=default_token
//  2. 任务管理 → 新增 BEAN 任务，JobHandler 填 demoJob，手动执行验证
package main

import (
	"context"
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
	)

	// 注册任务：返回值即执行成功消息（调度中心「执行备注」列可见）；失败直接 panic 即可
	exec.RegTask("demoJob", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "收到参数: %q", req.ExecutorParams)
		time.Sleep(200 * time.Millisecond) // 模拟业务耗时
		return "demoJob 执行完成"
	})

	// 默认任务日志只打印控制台（带 jobId/logId/handler）。
	// 如需在调度中心「执行日志」页面查看，启用文件+控制台实现：
	//   xxl.WithJobLogger(xxl.NewFileAndConsoleJobLogger("./logs", 30))

	// Run 阻塞运行；收到 SIGINT/SIGTERM/SIGQUIT 或 exec.Stop() 后优雅停机
	if err := exec.Run(); err != nil {
		log.Fatalf("执行器异常退出: %v", err)
	}
	log.Println("执行器已优雅退出")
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
