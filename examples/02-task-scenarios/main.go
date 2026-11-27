// 02-task-scenarios 常见任务场景集合，用于本地联调与验证。
//
// 运行：go run ./examples/02-task-scenarios
//
// 调度中心配置：执行器 AppName=demo-executor，AccessToken=default_token；
// 新增 BEAN 任务，JobHandler 填下方任一场景名，手动执行验证。
//
// 场景一览：
//
//	demoSuccess     正常成功
//	demoFail        业务失败（panic 上报）
//	demoPanic       panic 兜底（进程不退出）
//	demoLongRunning 长任务（验证 终止/覆盖之前调度/优雅停机）
//	demoTimeout     执行超时（任务超时时间配 10s）
//	demoSerialSlow  阻塞策略对比（SERIAL / DISCARD / COVER_EARLY）
//	demoLog         执行日志滚动加载
//	demoSharding    分片广播
//	demoParam       参数与任务信息透传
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
		// 文件+控制台日志：本地联调可在调度中心「执行日志」页面直接查看
		xxl.WithJobLogger(xxl.NewFileAndConsoleJobLogger(getEnv("XXL_LOG_DIR", "./logs"), 30)),
	)

	// 中间件示例：任务耗时统计写入执行日志（先 Use 再 RegTask）
	exec.Use(func(next xxl.TaskFunc) xxl.TaskFunc {
		return func(ctx context.Context, req *xxl.TriggerRequest) string {
			start := time.Now()
			msg := next(ctx, req)
			xxl.JobLog(ctx, "任务耗时: %s", time.Since(start))
			return msg
		}
	})

	registerScenarios(exec)

	if err := exec.Run(); err != nil {
		log.Fatalf("执行器异常退出: %v", err)
	}
}

func registerScenarios(exec *xxl.Executor) {
	// 场景：正常成功
	exec.RegTask("demoSuccess", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "收到参数: %q", req.ExecutorParams)
		return "执行成功"
	})

	// 场景：业务失败（panic 上报错误 → 回调失败，进程与后续调度不受影响）
	exec.RegTask("demoFail", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "模拟业务失败")
		panic("模拟业务失败：库存不足")
	})

	// 场景：panic 兜底（真实运行时异常也会被 recover，转为失败回调）
	exec.RegTask("demoPanic", func(ctx context.Context, req *xxl.TriggerRequest) string {
		var m map[string]int
		m["boom"] = 1 // 向 nil map 写入，故意触发 panic
		return "不会执行到这里"
	})

	// 场景：长任务（监听 ctx，用于验证 终止/覆盖之前调度/优雅停机）
	exec.RegTask("demoLongRunning", func(ctx context.Context, req *xxl.TriggerRequest) string {
		for i := 0; i < 60; i++ {
			select {
			case <-ctx.Done():
				xxl.JobLog(ctx, "任务被终止: %v", ctx.Err())
				panic("任务被终止: " + ctx.Err().Error())
			case <-time.After(time.Second):
				xxl.JobLog(ctx, "长任务执行中... %d/60s", i+1)
			}
		}
		return "长任务完成"
	})

	// 场景：超时（任务配置"超时时间"=10s，本任务睡 30s → 观察超时失败回调）
	exec.RegTask("demoTimeout", func(ctx context.Context, req *xxl.TriggerRequest) string {
		select {
		case <-ctx.Done():
			panic("任务超时被取消: " + ctx.Err().Error())
		case <-time.After(30 * time.Second):
			return "30s 内正常完成"
		}
	})

	// 场景：阻塞策略对比（睡 3s，连续点"执行一次"对比三种策略）
	exec.RegTask("demoSerialSlow", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "demoSerialSlow start, logId=%d", req.LogID)
		select {
		case <-ctx.Done():
			panic("被终止: " + ctx.Err().Error())
		case <-time.After(3 * time.Second):
		}
		return "demoSerialSlow done"
	})

	// 场景：执行日志滚动加载（写 30 行日志，调度中心"执行日志"窗口滚动查看）
	exec.RegTask("demoLog", func(ctx context.Context, req *xxl.TriggerRequest) string {
		for i := 1; i <= 30; i++ {
			xxl.JobLog(ctx, "第 %d 行日志：模拟业务输出", i)
		}
		return "日志写入完成"
	})

	// 场景：分片广播（路由策略选"分片广播"时，观察 index/total 与执行节点）
	exec.RegTask("demoSharding", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "分片参数 index=%d total=%d", req.BroadcastIndex, req.BroadcastTotal)
		return fmt.Sprintf("分片 %d/%d 执行完成", req.BroadcastIndex, req.BroadcastTotal)
	})

	// 场景：参数/任务信息透传
	exec.RegTask("demoParam", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "jobId=%d handler=%s logId=%d param=%q",
			req.JobID, req.ExecutorHandler, req.LogID, req.ExecutorParams)
		return "参数已回显，见执行日志"
	})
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
