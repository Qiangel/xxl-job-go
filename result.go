package xxl

import (
	"context"
	"time"
)

// ResultInfo 一次任务回调的结果信息（供 WithResultDecorator 统一加工回调备注）。
//
// 回调覆盖的路径：成功 / 业务 panic / 超时 / 取消 / kill·覆盖·停机终止 / 排队未执行被终止。
type ResultInfo struct {
	// Code 回调结果码：200 成功，500 失败
	Code int
	// Msg 业务返回值或执行器给出的失败原因
	Msg string
	// Elapsed 已执行任务的耗时；未执行（排队中被终止）为 0
	Elapsed time.Duration
	// Executed 是否真正执行过：false 表示排队中被终止，任务未开始执行
	Executed bool
	// Meta 任务元信息（jobId/logId/handler/分片等）
	Meta JobMeta
}

// decorateResult 应用结果装饰器：未配置时返回原消息；
// 装饰器 panic 时回退原消息并记录运行日志，不影响回调。
func decorateResult(ctx context.Context, fn func(context.Context, ResultInfo) string, info ResultInfo) (msg string) {
	msg = info.Msg
	if fn == nil {
		return msg
	}
	defer func() {
		if r := recover(); r != nil {
			logError("result decorator panic recovered, jobId:%d logId:%d: %v", info.Meta.JobID, info.Meta.LogID, r)
			msg = info.Msg
		}
	}()
	return fn(ctx, info)
}
