package xxl

// LogHandler 调度中心日志查询处理器（可选）。
//
// /log 查询优先级：
//  1. SetLogHandler 设置的自定义实现（如查询 ELK/数据库）
//  2. 内置文件日志实现自带读取（未设置时自动读取其目录）
//  3. 其余情况返回备注（日志已输出到控制台/自定义系统）
type LogHandler func(req *LogRequest) *LogResponse

// SetLogHandler 自定义日志查询处理器（可选）
func (e *Executor) SetLogHandler(h LogHandler) {
	e.handlerMu.Lock()
	defer e.handlerMu.Unlock()
	e.logHandler = h
}
