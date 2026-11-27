package xxl

// Response 统一响应模型（对齐 xxl-job 3.5.0 com.xxl.tool.response.Response）
type Response struct {
	Code int    `json:"code"`           // 200 成功，其他失败
	Msg  string `json:"msg"`            // 提示信息
	Data any    `json:"data,omitempty"` // 业务数据
}

// TriggerRequest 调度触发请求（对齐 3.5.0 TriggerRequest）
type TriggerRequest struct {
	JobID                 int64  `json:"jobId"`                 // 任务 ID
	ExecutorHandler       string `json:"executorHandler"`       // 任务标识（JobHandler）
	ExecutorParams        string `json:"executorParams"`        // 任务参数
	ExecutorBlockStrategy string `json:"executorBlockStrategy"` // 阻塞处理策略
	ExecutorTimeout       int64  `json:"executorTimeout"`       // 任务超时时间（秒），大于 0 生效
	LogID                 int64  `json:"logId"`                 // 本次调度日志 ID
	LogDateTime           int64  `json:"logDateTime"`           // 本次调度时间（毫秒时间戳）
	GlueType              string `json:"glueType"`              // 任务模式（Go 执行器仅支持 BEAN）
	GlueSource            string `json:"glueSource"`            // GLUE 脚本内容（BEAN 模式不使用）
	GlueUpdatetime        int64  `json:"glueUpdatetime"`        // GLUE 脚本更新时间（BEAN 模式不使用）
	BroadcastIndex        int64  `json:"broadcastIndex"`        // 分片参数：当前分片序号（从 0 开始）
	BroadcastTotal        int64  `json:"broadcastTotal"`        // 分片参数：总分片数
}

// KillRequest 终止任务请求
type KillRequest struct {
	JobID int64 `json:"jobId"` // 任务 ID
}

// IdleBeatRequest 忙碌检测请求
type IdleBeatRequest struct {
	JobID int64 `json:"jobId"` // 任务 ID
}

// LogRequest 日志滚动查询请求
type LogRequest struct {
	LogID       int64 `json:"logId"`       // 调度日志 ID
	LogDateTime int64 `json:"logDateTime"` // 调度时间（毫秒时间戳）
	FromLineNum int   `json:"fromLineNum"` // 起始行号（从该行滚动加载）
}

// LogData 日志查询响应内容（对齐 3.5.0 LogData）
type LogData struct {
	FromLineNum int    `json:"fromLineNum"` // 本次请求起始行号
	ToLineNum   int    `json:"toLineNum"`   // 日志结束行号
	LogContent  string `json:"logContent"`  // 日志内容
	IsEnd       bool   `json:"isEnd"`       // 是否已到文件末尾
}

// LogResponse /log 接口响应
type LogResponse struct {
	Code int     `json:"code"` // 200 成功，其他失败
	Msg  string  `json:"msg"`  // 提示信息
	Data LogData `json:"data"` // 日志内容
}

// RegistryRequest 执行器注册/摘除请求
type RegistryRequest struct {
	RegistryGroup string `json:"registryGroup"` // 固定 EXECUTOR
	RegistryKey   string `json:"registryKey"`   // 执行器标识（appname）
	RegistryValue string `json:"registryValue"` // 执行器地址
}

// CallbackRequest 任务结果回调请求
type CallbackRequest struct {
	CallbackList []CallbackData `json:"callbackList"`
}

// CallbackData 单次调度的执行结果（对齐 3.5.0 CallbackData）
type CallbackData struct {
	LogID       int64  `json:"logId"`       // 调度日志 ID
	LogDateTime int64  `json:"logDateTime"` // 调度时间（毫秒时间戳）
	HandleCode  int    `json:"handleCode"`  // 200 成功，500 失败
	HandleMsg   string `json:"handleMsg"`   // 执行消息
}
