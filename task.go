package xxl

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

// TaskFunc 任务执行函数。
//
// ctx 携带任务控制上下文（超时、终止）、任务元信息（JobMetaFromContext）与任务日志。
// 实现应监听 ctx.Done() 以支持超时控制与 kill/COVER_EARLY 终止；任务内通过 JobLog 写执行日志。
//
// 返回值作为执行成功消息回调给调度中心；任务失败建议直接 panic，
// 执行器统一 recover 后按失败回调（回调消息即 panic 内容），
// 不会影响进程存活与后续调度。
type TaskFunc func(ctx context.Context, req *TriggerRequest) string

// safeExec 安全执行任务函数：panic 兜底转为 error（堆栈写入任务日志），
// 保证单次任务异常不影响 worker 线程存活与后续调度
func safeExec(fn TaskFunc, ctx context.Context, req *TriggerRequest) (msg string, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
			jobLogError(ctx, "----------- xxl-job job execute exception -----------")
			jobLogError(ctx, "%s", debug.Stack())
		}
	}()
	msg = fn(ctx, req)
	return msg, nil
}

// finalizeResult 判定最终执行结果（终止/超时/取消优先于任务自身返回值）
func finalizeResult(ctx context.Context, jt *jobThread, msg string, execErr error) (int, string) {
	stopped, reason := jt.stopInfo()
	switch {
	case stopped:
		// 线程已终止（kill/COVER_EARLY/停机）：对齐 Java 端，如实回调失败而非任务自身结果
		return FailureCode, reason + " [job running, killed]"
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return FailureCode, "job execute timeout"
	case ctx.Err() != nil:
		return FailureCode, "job canceled: " + ctx.Err().Error()
	case execErr != nil:
		return FailureCode, "job execute error: " + execErr.Error()
	default:
		return SuccessCode, msg
	}
}

// execute 执行单次触发：超时控制、链路追踪、框架日志、结果回调。
//
// 日志分工：
//   - 框架行（start/Param/exception/end/Result）由执行器写入 JobLogger
//   - 业务行由任务内 xxl.JobLog 写入
//   - WithTracer 若配置，会包住"整次执行"（含框架行），使所有行携带同一 span
func (e *Executor) execute(jt *jobThread, req *TriggerRequest) {
	startTime := time.Now()

	// 任务级上下文：线程 ctx 之上叠加超时控制
	var ctx context.Context
	var cancel context.CancelFunc
	if req.ExecutorTimeout > 0 {
		ctx, cancel = context.WithTimeout(jt.ctx, time.Duration(req.ExecutorTimeout)*time.Second)
	} else {
		ctx, cancel = context.WithCancel(jt.ctx)
	}
	defer cancel()

	// 注入任务元信息与任务日志，业务函数与日志实现均可通过 ctx 获取
	meta := jobMetaFromRequest(req)
	ctx = withJobMeta(ctx, meta)
	ctx = withJobLogger(ctx, e.opts.JobLogger)

	result := &CallbackData{
		LogID:       req.LogID,
		LogDateTime: req.LogDateTime,
		HandleCode:  SuccessCode,
	}

	// body 为一次完整执行：框架行 + 业务函数 + 结果行
	body := func(ctx context.Context) {
		e.opts.JobLogger.Info(ctx, "----------- xxl-job job execute start -----------")
		e.opts.JobLogger.Info(ctx, "Param: %s", req.ExecutorParams)

		msg, execErr := safeExec(jt.handler, ctx, req)
		code, handleMsg := finalizeResult(ctx, jt, msg, execErr)
		// 统一装饰最终备注（成功/失败/超时/终止均生效），任务日志 Result 行与回调保持一致
		handleMsg = decorateResult(ctx, e.opts.ResultDecorator, ResultInfo{
			Code:     code,
			Msg:      handleMsg,
			Elapsed:  time.Since(startTime),
			Executed: true,
			Meta:     meta,
		})

		logFn := e.opts.JobLogger.Info
		finish := "finish"
		if code != SuccessCode {
			logFn = e.opts.JobLogger.Error
			finish = "error"
		}
		logFn(ctx, "----------- xxl-job job execute end(%s) -----------", finish)
		logFn(ctx, "Result: handleCode=%d, handleMsg=%s", code, handleMsg)

		result.HandleCode = code
		result.HandleMsg = handleMsg
	}

	// 链路追踪包装（可选）：span 覆盖 start/end 行与业务执行
	func() {
		defer func() {
			if r := recover(); r != nil {
				logError("task execution panic recovered, jobId:%d logId:%d: %v", req.JobID, req.LogID, r)
				result.HandleCode = FailureCode
				result.HandleMsg = decorateResult(ctx, e.opts.ResultDecorator, ResultInfo{
					Code:     FailureCode,
					Msg:      fmt.Sprintf("task panic: %v", r),
					Elapsed:  time.Since(startTime),
					Executed: true,
					Meta:     meta,
				})
			}
		}()
		if e.opts.Tracer != nil {
			e.opts.Tracer(ctx, meta, body)
		} else {
			body(ctx)
		}
	}()

	e.pushCallback(result)
}
