package xxl

import (
	"context"
	"fmt"
	"io"
	"os"
)

// JobLogger 任务日志接口（库内唯一日志接口）。
//
// 执行器在任务执行期间调用 Info/Error 输出框架行（开始/参数/结束/结果/异常）
// 与业务行（JobLog）。任务元信息与链路信息均在 ctx 中，可通过 JobMetaFromContext 获取。
type JobLogger interface {
	Info(ctx context.Context, format string, args ...any)
	Error(ctx context.Context, format string, args ...any)
}

// JobMeta 单次调度任务元信息
type JobMeta struct {
	JobID          int64  // 任务 ID
	LogID          int64  // 本次调度日志 ID
	LogDateTime    int64  // 本次调度时间（毫秒时间戳）
	Handler        string // 任务标识（JobHandler）
	BroadcastIndex int64  // 分片序号
	BroadcastTotal int64  // 分片总数
}

// jobMetaFromRequest 从触发请求提取任务元信息
func jobMetaFromRequest(req *TriggerRequest) JobMeta {
	return JobMeta{
		JobID:          req.JobID,
		LogID:          req.LogID,
		LogDateTime:    req.LogDateTime,
		Handler:        req.ExecutorHandler,
		BroadcastIndex: req.BroadcastIndex,
		BroadcastTotal: req.BroadcastTotal,
	}
}

type jobMetaKey struct{}
type jobLogKey struct{}

func withJobMeta(ctx context.Context, meta JobMeta) context.Context {
	return context.WithValue(ctx, jobMetaKey{}, meta)
}

// JobMetaFromContext 从任务上下文获取元信息。
// 仅在任务执行期间的 ctx（含业务函数派生的 ctx）中存在；其他场景返回 ok=false。
func JobMetaFromContext(ctx context.Context) (JobMeta, bool) {
	meta, ok := ctx.Value(jobMetaKey{}).(JobMeta)
	return meta, ok
}

func withJobLogger(ctx context.Context, l JobLogger) context.Context {
	return context.WithValue(ctx, jobLogKey{}, l)
}

// JobLog 向当前任务日志写一行（Info 级别），仅在任务执行期间有效，其他场景为 no-op。
func JobLog(ctx context.Context, format string, args ...any) {
	if l, ok := ctx.Value(jobLogKey{}).(JobLogger); ok {
		l.Info(ctx, format, args...)
	}
}

// jobLogError 内部使用：向当前任务日志写一行（Error 级别）
func jobLogError(ctx context.Context, format string, args ...any) {
	if l, ok := ctx.Value(jobLogKey{}).(JobLogger); ok {
		l.Error(ctx, format, args...)
	}
}

// consoleJobLogger 默认任务日志实现：只打印控制台（带 jobId/logId/handler）
type consoleJobLogger struct {
	infoOut io.Writer
	errOut  io.Writer
}

// NewConsoleJobLogger 创建控制台日志实现（不写文件）
func NewConsoleJobLogger() JobLogger {
	return &consoleJobLogger{infoOut: os.Stdout, errOut: os.Stderr}
}

func (l *consoleJobLogger) Info(ctx context.Context, format string, args ...any) {
	l.print(l.infoOut, "INFO", ctx, format, args)
}

func (l *consoleJobLogger) Error(ctx context.Context, format string, args ...any) {
	l.print(l.errOut, "ERROR", ctx, format, args)
}

func (l *consoleJobLogger) print(out io.Writer, level string, ctx context.Context, format string, args []any) {
	meta, _ := JobMetaFromContext(ctx)
	fmt.Fprintf(out, "[XXL-JOB][%s][jobId=%d][logId=%d][%s] %s\n",
		level, meta.JobID, meta.LogID, meta.Handler, fmt.Sprintf(format, args...))
}
