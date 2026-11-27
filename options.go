package xxl

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Tracer 任务链路追踪器：包住"整次任务执行"（含框架 start/end 行）。
// next 返回后结束 span，即可让任务日志（框架行与业务行）全部携带同一 trace。
type Tracer func(ctx context.Context, meta JobMeta, next func(ctx context.Context))

// Options 执行器配置项
type Options struct {
	// AdminAddresses 调度中心地址列表，支持逗号分隔；自动补全 /api 后缀
	AdminAddresses []string
	// AccessToken 通讯令牌，需与调度中心执行器配置一致；
	// 为空时默认拒绝启动（AllowInsecureNoToken 可显式豁免，仅建议本地联调）
	AccessToken string
	// AllowInsecureNoToken 显式允许空令牌运行（不安全，仅本地联调）
	AllowInsecureNoToken bool
	// AppName 执行器标识（appname），需与调度中心执行器配置一致
	AppName string
	// ExecutorIP 执行器注册 IP，为空自动探测本机出口 IP
	ExecutorIP string
	// ExecutorPort 执行器监听端口
	ExecutorPort int
	// Address 完整注册地址（如 http://ip:port），优先级高于 ip:port 拼接，
	// 适用于容器 NAT 等注册地址与监听地址不一致的场景
	Address string
	// Timeout 与调度中心通讯超时，有效区间 1s~10s，区间外回落 3s（对齐 Java 端）
	Timeout time.Duration
	// RegistryInterval 注册心跳间隔，须小于调度中心 BEAT_TIMEOUT（30s）
	RegistryInterval time.Duration
	// JobThreadIdleTime 任务线程空闲回收时间
	JobThreadIdleTime time.Duration
	// CallbackRetryInterval 落盘失败回调的重试间隔
	CallbackRetryInterval time.Duration
	// CallbackDir 失败回调落盘目录（进程重启后自动续传）
	CallbackDir string
	// JobLogger 任务日志实现，未配置时默认使用控制台实现
	JobLogger JobLogger
	// Tracer 任务链路追踪包装器（可选）
	Tracer Tracer
	// ResultDecorator 回调备注装饰器（可选）：对最终回调备注统一加工（如追加耗时/分片/状态标题）
	ResultDecorator func(ctx context.Context, info ResultInfo) string
}

// Option 配置选项
type Option func(*Options)

func newOptions(opts ...Option) Options {
	o := Options{
		ExecutorPort:          DefaultExecutorPort,
		AppName:               DefaultAppName,
		Timeout:               DefaultTimeout,
		RegistryInterval:      defaultRegistryInterval,
		JobThreadIdleTime:     defaultJobThreadIdleTime,
		CallbackRetryInterval: defaultCallbackRetryInterval,
	}
	for _, opt := range opts {
		opt(&o)
	}
	// 通讯超时收敛到有效区间
	if o.Timeout < minTimeout || o.Timeout > maxTimeout {
		o.Timeout = DefaultTimeout
	}
	if o.ExecutorIP == "" {
		o.ExecutorIP = localIP()
	}
	if o.CallbackDir == "" {
		o.CallbackDir = filepath.Join(os.TempDir(), "xxl-job-callbacks")
	}
	if o.RegistryInterval <= 0 {
		o.RegistryInterval = defaultRegistryInterval
	}
	if o.JobThreadIdleTime <= 0 {
		o.JobThreadIdleTime = defaultJobThreadIdleTime
	}
	if o.CallbackRetryInterval <= 0 {
		o.CallbackRetryInterval = defaultCallbackRetryInterval
	}
	if o.JobLogger == nil {
		o.JobLogger = NewConsoleJobLogger()
	}
	o.AdminAddresses = normalizeAdminAddresses(o.AdminAddresses)
	return o
}

// normalizeAdminAddresses 规整调度中心地址：拆分逗号、去除尾部斜杠、补全 /api 后缀、去重
func normalizeAdminAddresses(addrs []string) []string {
	out := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		for _, item := range strings.Split(addr, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			item = strings.TrimSuffix(item, "/")
			if !strings.HasSuffix(item, "/api") {
				item += "/api"
			}
			if _, dup := seen[item]; dup {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	return out
}

// localIP 探测本机出口 IP，失败时回退 127.0.0.1
func localIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return "127.0.0.1"
	}
	defer conn.Close()
	if addr, ok := conn.LocalAddr().(*net.UDPAddr); ok {
		return addr.IP.String()
	}
	return "127.0.0.1"
}

// AdminAddresses 设置调度中心地址，支持多个地址（容灾）与逗号分隔写法
func AdminAddresses(addrs ...string) Option {
	return func(o *Options) { o.AdminAddresses = append(o.AdminAddresses, addrs...) }
}

// AccessToken 设置通讯令牌（生产环境必须配置）
func AccessToken(token string) Option {
	return func(o *Options) { o.AccessToken = token }
}

// AllowInsecureNoToken 显式允许空令牌运行（不安全，仅本地联调用）
func AllowInsecureNoToken() Option {
	return func(o *Options) { o.AllowInsecureNoToken = true }
}

// AppName 设置执行器标识
func AppName(name string) Option {
	return func(o *Options) { o.AppName = name }
}

// ExecutorIP 设置执行器注册 IP（默认自动探测）
func ExecutorIP(ip string) Option {
	return func(o *Options) { o.ExecutorIP = ip }
}

// ExecutorPort 设置执行器监听端口（默认 9999）
func ExecutorPort(port int) Option {
	return func(o *Options) { o.ExecutorPort = port }
}

// Address 设置完整注册地址（默认按 ip:port 拼接）
func Address(addr string) Option {
	return func(o *Options) { o.Address = addr }
}

// Timeout 设置与调度中心通讯超时（有效区间 1s~10s）
func Timeout(d time.Duration) Option {
	return func(o *Options) { o.Timeout = d }
}

// RegistryInterval 设置注册心跳间隔
func RegistryInterval(d time.Duration) Option {
	return func(o *Options) { o.RegistryInterval = d }
}

// JobThreadIdleTime 设置任务线程空闲回收时间
func JobThreadIdleTime(d time.Duration) Option {
	return func(o *Options) { o.JobThreadIdleTime = d }
}

// CallbackRetryInterval 设置落盘失败回调的重试间隔
func CallbackRetryInterval(d time.Duration) Option {
	return func(o *Options) { o.CallbackRetryInterval = d }
}

// CallbackDir 设置失败回调落盘目录
func CallbackDir(dir string) Option {
	return func(o *Options) { o.CallbackDir = dir }
}

// WithJobLogger 设置任务日志实现（默认控制台；内置文件+控制台见 NewFileAndConsoleJobLogger）
func WithJobLogger(l JobLogger) Option {
	return func(o *Options) { o.JobLogger = l }
}

// WithTracer 设置任务链路追踪包装器（可选）
func WithTracer(t Tracer) Option {
	return func(o *Options) { o.Tracer = t }
}

// WithResultDecorator 设置回调备注装饰器（可选）：成功/失败/超时/终止/排队未执行等回调均会经过它
func WithResultDecorator(fn func(ctx context.Context, info ResultInfo) string) Option {
	return func(o *Options) { o.ResultDecorator = fn }
}
