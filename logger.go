package xxl

import (
	"log"
	"os"
)

// runtimeLogger 执行器运行日志（注册、回调、启停等内部状态日志）。
// 不对外提供日志接口：如需统一收集，由容器/进程采集 stdout/stderr 即可。
var runtimeLogger = log.New(os.Stderr, "[xxl-job] ", log.LstdFlags)

func logInfo(format string, args ...any) {
	runtimeLogger.Printf("INFO  "+format, args...)
}

func logError(format string, args ...any) {
	runtimeLogger.Printf("ERROR "+format, args...)
}
