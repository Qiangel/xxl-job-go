package xxl

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errThreadStopped = errors.New("job thread has been stopped")
	errQueueFull     = errors.New("trigger queue is full")
)

// jobThread 单任务串行执行线程：每个 jobId 一个实例，内部维护触发队列，
// 同一任务严格按触发顺序串行执行——"单机串行"阻塞策略的载体。
//
// 生命周期：首次触发创建 → 持续串行消费队列 → 空闲超时自动回收 →
// kill/COVER_EARLY/停机时终止（运行中任务回调失败，排队触发回调"未执行"）。
type jobThread struct {
	executor    *Executor
	jobID       int64
	handlerName string
	handler     TaskFunc

	queue  chan *TriggerRequest // 待执行触发队列
	ctx    context.Context      // 线程级上下文：终止时取消，运行中任务随之退出
	cancel context.CancelFunc
	stopCh chan struct{} // 终止信号

	mu      sync.Mutex
	logIDs  map[int64]struct{} // 触发去重集合（队列中或执行中的 logId）
	stopped bool               // 是否已终止
	reason  string             // 终止原因（stopped 后不可变）

	running atomic.Bool // 是否正在执行任务
}

// newJobThread 创建并启动任务线程（调用方须持有 executor.threadsMu）
func newJobThread(e *Executor, jobID int64, handlerName string, handler TaskFunc) *jobThread {
	jt := &jobThread{
		executor:    e,
		jobID:       jobID,
		handlerName: handlerName,
		handler:     handler,
		queue:       make(chan *TriggerRequest, triggerQueueCapacity),
		stopCh:      make(chan struct{}),
		logIDs:      make(map[int64]struct{}),
	}
	jt.ctx, jt.cancel = context.WithCancel(context.Background())
	e.threadsWG.Add(1)
	go jt.loop()
	return jt
}

// push 触发入队，logId 去重（对齐 Java 端 triggerLogIdSet 语义）。
// logId 为 0 视为手动触发（如 curl 联调），不做去重。
// 返回错误表示：重复触发 / 队列已满 / 线程已终止。
// 注意：本方法必须在持有 executor.threadsMu 时调用——与空闲回收互斥，保证不丢触发。
func (jt *jobThread) push(req *TriggerRequest) error {
	jt.mu.Lock()
	if jt.stopped {
		jt.mu.Unlock()
		return errThreadStopped
	}
	if req.LogID != 0 {
		if _, dup := jt.logIDs[req.LogID]; dup {
			jt.mu.Unlock()
			return fmt.Errorf("repeat trigger job, logId:%d", req.LogID)
		}
		jt.logIDs[req.LogID] = struct{}{}
	}
	jt.mu.Unlock()

	select {
	case jt.queue <- req:
		logInfo("trigger queued, jobId=%d queue=%d/%d", jt.jobID, len(jt.queue), cap(jt.queue))
		return nil
	default: // 队列已满
		jt.forget(req.LogID)
		return errQueueFull
	}
}

// forget 触发出队/入队失败后移除去重标记
func (jt *jobThread) forget(logID int64) {
	jt.mu.Lock()
	delete(jt.logIDs, logID)
	jt.mu.Unlock()
}

// busy 是否忙碌：正在执行或队列中存在待执行触发
func (jt *jobThread) busy() bool {
	return jt.running.Load() || len(jt.queue) > 0
}

// stopInfo 终止状态与原因（供任务执行完成后判断是否覆盖任务自身结果）
func (jt *jobThread) stopInfo() (stopped bool, reason string) {
	jt.mu.Lock()
	defer jt.mu.Unlock()
	return jt.stopped, jt.reason
}

// stop 终止线程：运行中任务经 ctx 取消退出后按终止原因回调失败，排队触发回调"未执行"
func (jt *jobThread) stop(reason string) {
	jt.mu.Lock()
	if jt.stopped {
		jt.mu.Unlock()
		return
	}
	jt.stopped = true
	jt.reason = reason
	close(jt.stopCh)
	jt.cancel()
	jt.mu.Unlock()
}

// loop 工作循环：串行消费触发队列，空闲超时自动回收
func (jt *jobThread) loop() {
	defer jt.executor.threadsWG.Done()

	idle := time.NewTimer(jt.executor.opts.JobThreadIdleTime)
	defer idle.Stop()

	for {
		// 终止优先检查：select 命中就绪分支是随机的，先显式检查避免终止后仍执行队列任务
		select {
		case <-jt.stopCh:
			jt.drainKilled()
			return
		default:
		}

		select {
		case <-jt.stopCh:
			jt.drainKilled()
			return

		case req := <-jt.queue:
			jt.forget(req.LogID)
			jt.running.Store(true)
			jt.executor.execute(jt, req)
			jt.running.Store(false)
			resetTimer(idle, jt.executor.opts.JobThreadIdleTime)

		case <-idle.C:
			if jt.recycleIfIdle() {
				return
			}
			resetTimer(idle, jt.executor.opts.JobThreadIdleTime)
		}
	}
}

// recycleIfIdle 空闲回收：无排队触发且未被终止时，将自身从执行器摘除并退出。
// 全程持有 executor.threadsMu，与 push（触发入队）互斥，保证不丢触发。
func (jt *jobThread) recycleIfIdle() bool {
	e := jt.executor
	e.threadsMu.Lock()
	defer e.threadsMu.Unlock()

	if e.threads[jt.jobID] != jt || len(jt.queue) > 0 {
		return false
	}
	jt.stop("executor idle times over limit.")
	delete(e.threads, jt.jobID)
	return true
}

// drainKilled 终止后清空队列：排队中的触发逐条回调"未执行即被终止"（对齐 Java 端行为）
func (jt *jobThread) drainKilled() {
	for {
		select {
		case req := <-jt.queue:
			jt.forget(req.LogID)
			meta := jobMetaFromRequest(req)
			// 排队未执行即被终止：同样经过结果装饰器（Executed=false 可供业务区分）
			msg := decorateResult(withJobMeta(context.Background(), meta), jt.executor.opts.ResultDecorator, ResultInfo{
				Code:     FailureCode,
				Msg:      jt.reason + " [job not executed, in the job queue, killed.]",
				Executed: false,
				Meta:     meta,
			})
			jt.executor.pushCallback(&CallbackData{
				LogID:       req.LogID,
				LogDateTime: req.LogDateTime,
				HandleCode:  FailureCode,
				HandleMsg:   msg,
			})
		default:
			return
		}
	}
}

// resetTimer 重置定时器（先排空可能残留的触发）
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}
