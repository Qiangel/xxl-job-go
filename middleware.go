package xxl

// Middleware 任务中间件：包装 TaskFunc，用于注入耗时统计、链路追踪、参数校验等横切逻辑。
// 通过 Use 注册，执行顺序与注册顺序一致（先注册的在最外层）。
type Middleware func(next TaskFunc) TaskFunc

// chain 按注册顺序包装任务函数（调用方须持有 handlerMu）
func (e *Executor) chain(next TaskFunc) TaskFunc {
	for i := len(e.middlewares) - 1; i >= 0; i-- {
		next = e.middlewares[i](next)
	}
	return next
}
