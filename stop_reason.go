package xxl

// stopReason 任务线程终止原因，区分两种回调场景，统一用 `CODE: 说明` 格式：
//   - running：正在执行的任务被终止时的回调消息
//   - queued：排队中的触发被丢弃时的回调消息
type stopReason struct {
	running string
	queued  string
}

var (
	stopCoverEarly = stopReason{
		running: "COVER_EARLY: execution terminated, superseded by a newer trigger",
		queued:  "COVER_EARLY: queued trigger discarded, superseded by a newer trigger",
	}
	stopKill = stopReason{
		running: "KILL: execution terminated by scheduling center",
		queued:  "KILL: queued trigger discarded, job terminated by scheduling center",
	}
	stopShutdown = stopReason{
		running: "SHUTDOWN: execution terminated, executor is stopping",
		queued:  "SHUTDOWN: queued trigger discarded, executor is stopping",
	}
	stopHandlerChanged = stopReason{
		running: "HANDLER_CHANGED: execution terminated, job handler changed",
		queued:  "HANDLER_CHANGED: queued trigger discarded, job handler changed",
	}
	stopIdleRecycle = stopReason{
		running: "IDLE_RECYCLED: execution terminated, job thread recycled",
		queued:  "IDLE_RECYCLED: queued trigger discarded, job thread recycled",
	}
)
