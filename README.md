# xxl-job-go

**xxl-job-go** 是 [xxl-job](https://github.com/xuxueli/xxl-job) 的 Go 语言执行器，完整对齐 **xxl-job-core 3.5.0** 通讯协议，**零第三方依赖**。

English: a zero-dependency Go executor for xxl-job, fully compatible with xxl-job-core 3.5.0 (`/trigger /kill /log /beat /idleBeat`, `XXL-JOB-ACCESS-TOKEN` + `XXL-JOB-APPNAME` headers, `callbackList` callback format). Configuration is option-based (`xxl.NewExecutor(xxl.AdminAddresses(...), ...)`), and task handlers are plain Go functions (`xxl.TaskFunc`). See [Quick Start](#quick-start) below.

## 背景

公司一直在用 xxl-job，之前 Go 这边用的是 [xxl-job-executor-go](https://github.com/xxl-job/xxl-job-executor-go)，但该库长期无人维护且存在一些 bug，只能自己修改着用。

后因旧版本存在安全问题，调度中心需要升级到 xxl-job 3.5.0，协议与 2.x 不兼容，于是用 AI 重构了一版执行器，目前在公司使用。

如有需要可以直接拿去用，欢迎提 issue，谢谢～

## 特性

- **阻塞处理策略完整实现**（对齐 Java 端语义）：
  - `SERIAL_EXECUTION` 单机串行（默认）：触发进入队列，严格按序执行，不丢失调度
  - `DISCARD_LATER` 丢弃后续调度：任务运行中（含排队中）时拒绝本次触发
  - `COVER_EARLY` 覆盖之前调度：终止运行中任务及其排队触发，立即执行本次触发
- **触发去重**：logId 级别去重（对齐 Java 端 `triggerLogIdSet`），调度中心重试不会导致重复执行
- **执行保护**：任务超时控制（`executorTimeout`）、panic 统一兜底转失败回调、任务线程空闲自动回收
- **任务日志**：可插拔 `JobLogger`（默认控制台；内置"文件+控制台"实现），任务元信息注入 ctx（`xxl.JobMetaFromContext`），任务内通过 `xxl.JobLog(ctx, ...)` 写日志
- **回调可靠性**：异步回调不阻塞任务线程；失败自动落盘重试，进程重启后自动续传
- **多调度中心容灾**：`AdminAddresses` 支持多地址（逗号分隔），注册/回调自动切换
- **优雅停机**：停心跳 → 摘除注册 → 宽限等待任务自然完成 → 强制取消滞留任务 → 刷完回调后才退出
- **中间件机制**：`Use` 注入耗时统计等横切逻辑；`WithTracer` 让框架 start/end 行也处于同一 span 内

## 环境要求

- Go 1.21+
- xxl-job 调度中心 **3.5.0+**（3.5.0 起协议包含 `XXL-JOB-APPNAME` 头与新的 `callbackList` 回调格式，**不兼容 2.x 调度中心**）

## 快速开始

```bash
go get github.com/Qiangel/xxl-job-go
```

```go
package main

import (
	"context"

	xxl "github.com/Qiangel/xxl-job-go"
)

func main() {
	exec := xxl.NewExecutor(
		xxl.AdminAddresses("http://127.0.0.1:8080"), // 支持多地址、逗号分隔
		xxl.AccessToken("default_token"),                          // 与调度中心执行器配置一致
		xxl.AppName("demo-executor"),                              // 与调度中心执行器配置一致
	)

	exec.RegTask("demoJob", func(ctx context.Context, req *xxl.TriggerRequest) string {
		xxl.JobLog(ctx, "hello xxl-job, param: %s", req.ExecutorParams)
		return "job finished" // 返回值即成功回调消息
	})

	_ = exec.Run() // 阻塞运行；SIGINT/SIGTERM 或 exec.Stop() 后优雅退出
}
```

完整示例见 [examples/01-basic](examples/01-basic/main.go)。

调度中心配置：

1. 执行器管理 → 新增执行器：AppName 填 `demo-executor`，名称任意
2. 任务管理 → 新增任务：运行模式 `BEAN`，JobHandler 填 `demoJob`
3. 手动执行一次，可在控制台看到 `demoJob running` 输出（默认实现只打控制台；若要在 admin「执行日志」页面查看，见下方"任务日志"启用文件实现）

## 示例

按编号递进，建议按顺序阅读：

- [examples/01-basic](examples/01-basic/main.go)：最小可用示例（1 个任务）
- [examples/02-task-scenarios](examples/02-task-scenarios/main.go)：常见任务场景（成功 / 失败 / panic / 超时 / 长任务终止 / 阻塞策略对比 / 日志滚动 / 分片广播 / 参数透传）
- [examples/03-custom-logger](examples/03-custom-logger/main.go)：自定义任务日志实现（`JobLogger`）+ 执行备注装饰器（`WithResultDecorator`）
- [examples/04-tracing](examples/04-tracing/main.go)：链路追踪（`WithTracer` 让框架 start/end 行与业务行共享同一 span）

## 配置项

| Option | 说明 | 默认值 |
|---|---|---|
| `AdminAddresses(...)` | 调度中心根地址，支持多个/逗号分隔，自动补全 `/api`。3.5.0 为 `http://host:8080`（context-path 已改为 `/`，**不再带 `/xxl-job-admin`**，2.x 才需要） | 必填 |
| `AccessToken(token)` | 通讯令牌，与调度中心执行器配置一致；**为空默认拒绝启动**（`AllowInsecureNoToken()` 显式豁免，仅限本地联调） | 必须配置 |
| `AppName(name)` | 执行器标识（appname） | `golang-jobs` |
| `ExecutorIP(ip)` | 注册 IP | 自动探测本机出口 IP |
| `ExecutorPort(port)` | 监听端口 | `9999` |
| `Address(addr)` | 完整注册地址（容器 NAT 场景） | 按 `ip:port` 拼接 |
| `Timeout(d)` | 与调度中心通讯超时（1s~10s） | `3s` |
| `WithJobLogger(l)` | 任务日志实现：默认控制台；内置 `NewFileAndConsoleJobLogger(dir, days)`（写文件+控制台） | 控制台 |
| `WithTracer(t)` | 任务链路追踪包装（可选，框架 start/end 行也在 span 内） | 无 |
| `WithResultDecorator(fn)` | 回调备注装饰器（可选）：统一加工成功/失败/超时/终止/排队未执行的备注 | 无 |
| `CallbackDir(dir)` | 失败回调落盘目录 | 系统临时目录下 `xxl-job-callbacks` |
| `RegistryInterval(d)` | 注册心跳间隔（须 < 30s） | `20s` |
| `JobThreadIdleTime(d)` | 任务线程空闲回收时间 | `90s` |
| `CallbackRetryInterval(d)` | 落盘回调重试间隔 | `30s` |


## 阻塞处理策略

与调度中心任务配置的"阻塞处理策略"一致，随触发请求下发：

| 策略 | 行为 |
|---|---|
| `SERIAL_EXECUTION`（默认） | 触发进入本任务队列，前序执行完毕后依次执行；重复 logId 触发被去重拒绝 |
| `DISCARD_LATER` | 任务运行中（含排队中）时，本次触发直接返回失败 |
| `COVER_EARLY` | 终止运行中任务及其排队触发（均回调失败），本次触发立即执行 |

## 任务日志

唯一的日志接口是 `JobLogger`（`Info` / `Error`，均带 `ctx`）：

```go
type JobLogger interface {
	Info(ctx context.Context, format string, args ...any)
	Error(ctx context.Context, format string, args ...any)
}
```

- **默认实现**：只打印控制台（带 `jobId/logId/handler`），不写文件
- **内置文件+控制台**：`xxl.WithJobLogger(xxl.NewFileAndConsoleJobLogger(dir, 30))`，目录结构 `<dir>/yyyy-MM-dd/<logId>.log`，过期目录自动清理
- **自定义实现**：`xxl.WithJobLogger(myLogger)`（如对接 zap → ELK）；任务元信息用 `xxl.JobMetaFromContext(ctx)` 取
- **业务写日志**：`xxl.JobLog(ctx, format, args...)`
- **框架行**：execute start / Param / exception+堆栈 / end / Result，自动经同一实现输出
- **页面查询（可选）**：`exec.SetLogHandler(...)` 优先；未设置时内置文件实现自动读取；控制台/自定义实现返回备注
- **链路追踪**：`xxl.WithTracer(...)` 包住整次执行，start/end 行与业务行共享同一 span

```go
exec := xxl.NewExecutor(...,
	xxl.WithTracer(func(ctx context.Context, meta xxl.JobMeta, next func(context.Context)) {
		ctx, span := tracer.Start(ctx, "xxl-job/"+meta.Handler)
		defer span.End()
		next(ctx)
	}),
)
```

## 执行备注装饰（可选）

`WithResultDecorator` 可在**回调定稿前**统一加工备注，覆盖全部路径（成功、业务 panic、超时、取消、kill/覆盖/停机终止、排队未执行被终止），且任务日志 `Result` 行与调度中心「执行备注」保持一致。

```go
xxl.WithResultDecorator(func(ctx context.Context, r xxl.ResultInfo) string {
    title := "执行成功"
    if r.Code != xxl.SuccessCode {
        title = "执行失败"
    }
    if !r.Executed { // 排队中被终止，未真正执行
        return fmt.Sprintf("<br/>【%s】未执行<br/>%s", title, r.Msg)
    }
    return fmt.Sprintf("<br/>【%s】耗时: %s；分片: %d/%d<br/>%s",
        title, r.Elapsed.Round(time.Millisecond), r.Meta.BroadcastIndex, r.Meta.BroadcastTotal, r.Msg)
})
```

`ResultInfo` 字段：`Code`（200/500）、`Msg`（业务返回或失败原因）、`Elapsed`（耗时）、`Executed`（是否真正执行过）、`Meta`（jobId/logId/handler/分片）。

注意：
- 不配置时行为完全不变
- 装饰器自身 panic 会被兜底，回退原始消息，不影响回调
- admin 页面里多行换行用 `<br/>`；纯文本日志系统用 `\n`
- Java 端对 handleMsg 有 50000 字符截断，备注建议精简
- 分片广播的每个分片是独立触发/独立回调，单次回调内无法汇总全部分片结果

## 中间件

```go
// 须在 RegTask 之前 Use；执行顺序与注册顺序一致
exec.Use(func(next xxl.TaskFunc) xxl.TaskFunc {
	return func(ctx context.Context, req *xxl.TriggerRequest) string {
		start := time.Now()
		msg := next(ctx, req)
		xxl.JobLog(ctx, "task cost: %s", time.Since(start))
		return msg
	}
})
```

## 优雅停机

`Stop()` 或进程信号（SIGINT/SIGTERM/SIGQUIT）触发，流程：

1. 停止注册心跳
2. 关闭入站 HTTP（不再接受新触发）
3. 向调度中心摘除注册
4. 宽限期（10s）内等待运行中任务自然完成、排队触发依次消费——完成的任务正常回调成功
5. 宽限期满仍有任务：强制取消（ctx canceled），滞留任务与排队触发回调失败
6. 派发完回调队列；仍未送达的落盘，下次启动自动续传

## 与旧版 xxl-job-executor-go 的差异

| 项 | 旧版 | 本库 |
|---|---|---|
| 协议版本 | 2.x 为主，混合兼容 | 3.5.0 原生（`/trigger`、双 Header 鉴权、`callbackList` 回调） |
| 单机串行 | 未实现（等同丢弃） | 完整实现（队列排队执行） |
| 回调 | 同步、失败即丢 | 异步队列 + 重试 + 落盘续传 |
| 任务日志 | 占位实现 | 可插拔 `JobLogger`（默认控制台；内置文件+控制台），`JobLog` 助手 |
| 多调度中心 | 不支持 | 支持 |
| 依赖 | go-basic/ipv4 | 零依赖 |

## FAQ

**Q: 支持调度中心 2.x 吗？**
不支持。本库按 3.5.0 协议实现（3.5.0 调度中心要求执行器通讯携带 `XXL-JOB-APPNAME` 头），如需对接 2.x 请使用旧版库。

**Q: 支持 GLUE 模式吗？**
不支持，仅 BEAN 模式（Go 函数任务），这也是 Go 执行器的主流选择。

**Q: 任务如何感知终止（kill / 覆盖之前调度 / 停机）？**
任务函数收到的是可取消的 `ctx`，长任务应监听 `ctx.Done()`；被终止的任务会如实回调失败，调度中心日志可见。
**Q: 任务已执行成功后，在调度中心点"终止"会怎样？**
执行器仅在任务存在运行中/排队中的触发时才接受终止（返回成功），否则返回失败。调度中心只有收到成功才会把日志改写为"人为操作，主动终止"，因此对已结束任务点终止只会提示错误，不会把成功日志改成失败（Java 端执行器对 kill 永远返回成功，此为有意优化）。注意：终止按 jobId 维度，若同 jobId 有新执行正在运行，对旧日志点终止仍会终止新执行。

**Q: 安全默认值有哪些？**
- 未配置 `AccessToken` 时**拒绝启动**（`AllowInsecureNoToken()` 可显式豁免，仅限本地联调）；token/appname 采用常量时间比较
- 任务日志与回调落盘文件权限 `0600`、目录 `0700`（参数与执行结果可能含敏感数据，避免同机其他账号读取）
- 回调备注超长自动截断（50000 字符，对齐 Java 端），防止超大消息膨胀内存与调度中心存储
- 入站请求体限制 5MB，Header/Body 读取均有超时，仅接受 POST

## License

[MIT](LICENSE)
