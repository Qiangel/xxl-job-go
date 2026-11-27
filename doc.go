// Package xxl 是 xxl-job（https://github.com/xuxueli/xxl-job）的 Go 语言执行器实现，
// 对齐 xxl-job-core 3.5.0 通讯协议，仅依赖 Go 标准库。
//
// 核心特性：
//
//   - 完整实现三大阻塞处理策略：单机串行（排队执行，默认）/ 丢弃后续调度 / 覆盖之前调度
//   - 触发去重（logId 级别）、任务超时控制、panic 兜底
//   - 优雅停机：宽限期内等待任务自然完成，期满强制取消；回调送达后再退出
//   - 任务日志可插拔（JobLogger）：默认控制台；内置文件+控制台实现（调度中心"执行日志"窗口可直接查看）
//   - 异步回调 + 失败重试 + 落盘续传，进程重启不丢回调
//   - 多调度中心地址容灾、心跳注册、停机自动摘除
//   - 中间件机制 + WithTracer：框架 start/end 行也处于同一链路 span 内
//
// 快速开始：
//
//	exec := xxl.NewExecutor(
//		xxl.AdminAddresses("http://127.0.0.1:8080"),
//		xxl.AccessToken("default_token"),
//		xxl.AppName("demo-executor"),
//	)
//	exec.RegTask("demoJob", func(ctx context.Context, req *xxl.TriggerRequest) string {
//		xxl.JobLog(ctx, "hello xxl-job, param: %s", req.ExecutorParams)
//		return "job finished"
//	})
//	_ = exec.Run() // 阻塞运行；收到 SIGINT/SIGTERM 或调用 Stop() 后优雅退出
package xxl
