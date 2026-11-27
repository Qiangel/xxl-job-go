package xxl

import "time"

// 任务执行结果码（对齐 xxl-job ResponseCode）
const (
	SuccessCode = 200 // 执行成功
	FailureCode = 500 // 执行失败
)

// 通讯协议 Header（对齐 xxl-job-core 3.5.0 Const 定义）
const (
	HeaderAccessToken = "XXL-JOB-ACCESS-TOKEN"
	HeaderAppname     = "XXL-JOB-APPNAME"
)

// RegistryGroup 执行器注册分组（协议固定值）
const RegistryGroup = "EXECUTOR"

// 阻塞处理策略（对齐 xxl-job ExecutorBlockStrategyEnum，由调度中心随触发下发）
const (
	// BlockSerialExecution 单机串行：触发进入本任务队列，前序执行完毕后依次执行（默认策略）
	BlockSerialExecution = "SERIAL_EXECUTION"
	// BlockDiscardLater 丢弃后续调度：任务运行中（含排队中）时拒绝本次触发
	BlockDiscardLater = "DISCARD_LATER"
	// BlockCoverEarly 覆盖之前调度：终止运行中任务及其排队触发，立即执行本次触发
	BlockCoverEarly = "COVER_EARLY"
)

// 运行时参数默认值与上限
const (
	DefaultExecutorPort     = 9999
	DefaultAppName          = "golang-jobs"
	DefaultTimeout          = 3 * time.Second // 对齐 Java 端 xxl.job.timeout 默认值
	DefaultLogRetentionDays = 30

	minTimeout = time.Second      // admin 通讯超时有效区间下限（区间外回落默认值，对齐 Java 端）
	maxTimeout = 10 * time.Second // admin 通讯超时有效区间上限

	maxBodySize          = 5 << 20 // 入站请求体上限（对齐 Java 端 HttpObjectAggregator 5MB）
	triggerQueueCapacity = 64      // 单任务触发队列容量
	callbackQueueSize    = 1024    // 回调内存队列容量

	defaultRegistryInterval      = 20 * time.Second // 注册心跳间隔（须小于 admin BEAT_TIMEOUT 30s）
	defaultJobThreadIdleTime     = 90 * time.Second // 任务线程空闲回收时间
	defaultCallbackRetryInterval = 30 * time.Second // 落盘回调重试间隔

	httpReadTimeout     = 10 * time.Second  // 入站请求头读取超时
	httpBodyReadTimeout = 30 * time.Second  // 入站请求体整体读取超时（防慢速 body 长期占用 handler）
	httpWriteTimeout    = 30 * time.Second  // 响应写出超时（/log 读取大日志可能较慢，需放宽）
	httpIdleTimeout     = 120 * time.Second // 空闲连接超时
	httpShutdownTime    = 5 * time.Second   // 内嵌 HTTP Server 关闭超时

	graceShutdownTime = 10 * time.Second // 停机时等待任务自然完成的宽限期（对齐 Java 端 10s）
	forceShutdownTime = 20 * time.Second // 宽限期满强制取消后等待线程退出的最长时间

	logCleanupInterval = time.Hour // 过期任务日志清理周期

	maxHandleMsgLen = 50000 // 回调备注最大长度（对齐 Java 端截断阈值）
)
