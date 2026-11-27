package xxl

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// fileJobLogger 内置文件日志实现：写文件（可选同时打控制台）。
//
// 目录结构 <dir>/yyyy-MM-dd/<logId>.log，按天自动清理过期日志。
// 每行独立"打开→追加→关闭"，无需生命周期方法，句柄不会泄漏。
type fileJobLogger struct {
	dir           string
	retentionDays int
	console       *consoleJobLogger // 非 nil 时同时打印控制台

	mu          sync.Mutex
	lastCleanup time.Time
}

// NewFileAndConsoleJobLogger 创建"写文件 + 打印控制台"的任务日志实现。
// dir 为空时使用系统临时目录下 xxl-job-logs；retentionDays <= 0 时默认 30 天。
func NewFileAndConsoleJobLogger(dir string, retentionDays int) JobLogger {
	l := newFileLogger(dir, retentionDays)
	l.console = NewConsoleJobLogger().(*consoleJobLogger)
	return l
}

// newFileJobLogger 内部/测试用：仅写文件，不打印控制台
func newFileJobLogger(dir string, retentionDays int) *fileJobLogger {
	return newFileLogger(dir, retentionDays)
}

func newFileLogger(dir string, retentionDays int) *fileJobLogger {
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "xxl-job-logs")
	}
	if retentionDays <= 0 {
		retentionDays = DefaultLogRetentionDays
	}
	return &fileJobLogger{dir: dir, retentionDays: retentionDays}
}

func (l *fileJobLogger) Info(ctx context.Context, format string, args ...any) {
	l.write(ctx, format, args)
	if l.console != nil {
		l.console.Info(ctx, format, args...)
	}
}

func (l *fileJobLogger) Error(ctx context.Context, format string, args ...any) {
	l.write(ctx, format, args)
	if l.console != nil {
		l.console.Error(ctx, format, args...)
	}
}

// write 追加一行到任务日志文件
func (l *fileJobLogger) write(ctx context.Context, format string, args []any) {
	meta, _ := JobMetaFromContext(ctx)
	line := fmt.Sprintf(format, args...)

	l.mu.Lock()
	defer l.mu.Unlock()

	l.cleanupIfDue()

	path := l.logPath(meta)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		logError("create job log dir error, logId:%d: %v", meta.LogID, err)
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		logError("open job log file error, logId:%d: %v", meta.LogID, err)
		return
	}
	_, _ = f.WriteString(line + "\n")
	_ = f.Close()
}

// logPath 计算任务日志文件路径（logDateTime 无效时用当前时间）
func (l *fileJobLogger) logPath(meta JobMeta) string {
	day := time.Now()
	if meta.LogDateTime > 0 {
		day = time.UnixMilli(meta.LogDateTime)
	}
	return filepath.Join(l.dir, day.Format("2006-01-02"), fmt.Sprintf("%d.log", meta.LogID))
}

// cleanupIfDue 到期清理（调用方须持有 l.mu）
func (l *fileJobLogger) cleanupIfDue() {
	if time.Since(l.lastCleanup) < logCleanupInterval {
		return
	}
	l.lastCleanup = time.Now()
	l.cleanup()
}

// cleanup 删除超过保留天数的日志日期目录
func (l *fileJobLogger) cleanup() {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return
	}
	cutoff := time.Now().AddDate(0, 0, -l.retentionDays)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		day, err := time.ParseInLocation("2006-01-02", entry.Name(), time.Local)
		if err != nil || !day.Before(cutoff) {
			continue
		}
		_ = os.RemoveAll(filepath.Join(l.dir, entry.Name()))
	}
}

// query 内置文件实现自带的读取能力（未设置 SetLogHandler 时供 /log 使用）
func (l *fileJobLogger) query(req *LogRequest) *LogResponse {
	day := time.Now()
	if req.LogDateTime > 0 {
		day = time.UnixMilli(req.LogDateTime)
	}
	path := filepath.Join(l.dir, day.Format("2006-01-02"), fmt.Sprintf("%d.log", req.LogID))

	data, err := os.ReadFile(path)
	if err != nil {
		return &LogResponse{Code: SuccessCode, Data: LogData{FromLineNum: req.FromLineNum, IsEnd: true}}
	}
	text := strings.TrimSuffix(string(data), "\n")
	if text == "" {
		return &LogResponse{Code: SuccessCode, Data: LogData{FromLineNum: req.FromLineNum, IsEnd: true}}
	}
	lines := strings.Split(text, "\n")
	from := req.FromLineNum
	if from < 1 {
		from = 1
	}
	if from > len(lines) {
		return &LogResponse{Code: SuccessCode, Data: LogData{FromLineNum: from, ToLineNum: len(lines), IsEnd: true}}
	}
	return &LogResponse{Code: SuccessCode, Data: LogData{
		FromLineNum: from,
		ToLineNum:   len(lines),
		LogContent:  strings.Join(lines[from-1:], "\n") + "\n",
		IsEnd:       true,
	}}
}
