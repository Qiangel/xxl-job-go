package xxl

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Executor xxl-job 执行器。
//
// 使用方式：NewExecutor 创建 → RegTask 注册任务 → Run 启动并阻塞运行；
// 收到 SIGINT/SIGTERM/SIGQUIT 或调用 Stop() 后优雅停机：
// 停心跳 → 停止接入 → 摘除注册 → 宽限等待任务自然完成 → 强制取消滞留任务 → 刷完回调。
type Executor struct {
	opts Options

	handlers    map[string]TaskFunc // 已注册任务：handler 名 -> 任务函数（已包装中间件）
	middlewares []Middleware
	handlerMu   sync.RWMutex // 保护 handlers / middlewares / logHandler

	threads   map[int64]*jobThread // 运行时任务线程：jobId -> 线程
	threadsMu sync.Mutex
	threadsWG sync.WaitGroup

	server        *http.Server
	client        *http.Client
	callbackStore *callbackStore
	callbacks     *callbackDispatcher
	logHandler    LogHandler

	registryWG sync.WaitGroup
	stopOnce   sync.Once
	stopCh     chan struct{}
}

// NewExecutor 创建执行器
func NewExecutor(opts ...Option) *Executor {
	o := newOptions(opts...)
	return &Executor{
		opts:          o,
		handlers:      make(map[string]TaskFunc),
		threads:       make(map[int64]*jobThread),
		callbackStore: newCallbackStore(o.CallbackDir),
		client:        &http.Client{Timeout: o.Timeout},
		stopCh:        make(chan struct{}),
	}
}

// RegTask 注册任务处理函数（任务模式须为 BEAN，handler 与调度中心任务配置的 JobHandler 一致）。
// 须在 Use 之后调用，注册时即完成中间件包装；重复注册同名任务将被忽略。
func (e *Executor) RegTask(handler string, fn TaskFunc) {
	if handler == "" || fn == nil {
		logError("RegTask ignore invalid task, handler: %q", handler)
		return
	}
	e.handlerMu.Lock()
	defer e.handlerMu.Unlock()
	if _, dup := e.handlers[handler]; dup {
		logError("task handler duplicated, ignore re-register: %s", handler)
		return
	}
	e.handlers[handler] = e.chain(fn)
}

// Use 追加任务中间件，须在 RegTask 之前调用
func (e *Executor) Use(mws ...Middleware) {
	e.handlerMu.Lock()
	defer e.handlerMu.Unlock()
	e.middlewares = append(e.middlewares, mws...)
}

// Run 启动执行器并阻塞运行：
// 监听端口 → 启动回调派发 → 启动注册心跳；
// 收到 SIGINT/SIGTERM/SIGQUIT 或调用 Stop() 后优雅停机并返回。
func (e *Executor) Run() error {
	if err := e.start(); err != nil {
		return err
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	defer signal.Stop(quit)

	select {
	case <-quit:
	case <-e.stopCh:
	}
	e.shutdown()
	return nil
}

// Stop 触发优雅停机（幂等），与进程信号等价，Run 将随之返回
func (e *Executor) Stop() {
	e.shutdown()
}

// start 启动内嵌 HTTP 服务、回调派发与注册心跳
func (e *Executor) start() error {
	// 安全默认：未配置通讯令牌时拒绝启动（任意请求可触发/终止任务、读取任务日志）。
	// 本地联调可显式 AllowInsecureNoToken() 豁免。
	if e.opts.AccessToken == "" && !e.opts.AllowInsecureNoToken {
		return errors.New("access token empty: set AccessToken(...) for security, or AllowInsecureNoToken() explicitly for local debugging only")
	}
	if len(e.opts.AdminAddresses) == 0 {
		logError("admin addresses empty, executor will serve but never register")
	}

	// 先监听后注册：确保调度中心拿到注册地址即可触发成功
	ln, err := net.Listen("tcp", ":"+strconv.Itoa(e.opts.ExecutorPort))
	if err != nil {
		return fmt.Errorf("listen port %d error: %w", e.opts.ExecutorPort, err)
	}

	// 监听成功后启动流程均不失败，保证 Run 出错路径无残留协程
	e.startCallbacks()

	e.server = &http.Server{
		Addr:              ":" + strconv.Itoa(e.opts.ExecutorPort),
		Handler:           e.routes(),
		ReadHeaderTimeout: httpReadTimeout,
		ReadTimeout:       httpBodyReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
	go func() {
		if err := e.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logError("http server error: %v", err)
		}
	}()

	e.startRegistry()

	if e.opts.AccessToken == "" {
		logError("access token empty, running in INSECURE mode; configure AccessToken in production")
	}
	logInfo("executor started, address: %s, appname: %s, tasks: %d",
		e.registryAddress(), e.opts.AppName, len(e.handlers))
	return nil
}

// routes 构建入站路由（对齐 xxl-job-core 3.5.0 EmbedServer 的 uri 映射）
func (e *Executor) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/beat", postOnly(e.beatEndpoint))
	mux.HandleFunc("/idleBeat", postOnly(e.idleBeatEndpoint))
	mux.HandleFunc("/trigger", postOnly(e.triggerEndpoint))
	mux.HandleFunc("/kill", postOnly(e.killEndpoint))
	mux.HandleFunc("/log", postOnly(e.logEndpoint))
	return mux
}

// postOnly 仅允许 POST（对齐 3.5.0 EmbedServer 的方法校验）
func postOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, respFail("invalid request, HttpMethod not support."))
			return
		}
		h(w, r)
	}
}

// shutdown 统一停机流程（幂等）：
// 停心跳 → 停止接入新触发 → 摘除注册 → 宽限等待任务自然完成 →
// 强制取消滞留任务 → 刷完回调
func (e *Executor) shutdown() {
	e.stopOnce.Do(func() {
		// 1. 停止注册心跳与信号源
		close(e.stopCh)
		e.registryWG.Wait()

		// 2. 停止接入新触发（在途请求处理完成后返回）
		if e.server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), httpShutdownTime)
			defer cancel()
			_ = e.server.Shutdown(ctx)
		}

		// 3. 摘除注册：调度中心尽快将本执行器下线，避免继续路由新触发
		e.registryRemove()

		// 4. 宽限期内等待运行中/排队中任务自然完成（任务完成即正常回调成功）
		e.waitThreadsGracefully()

		// 5. 期满仍有任务：强制取消并限时等待退出（滞留任务与排队触发回调失败）
		e.stopAllThreads()
		e.waitThreadsTerminated()

		// 6. 派发完队列中的回调；仍未送达的落盘，等待下次启动续传
		e.stopCallbacks()

		logInfo("executor stopped, address: %s", e.registryAddress())
	})
}

// waitThreadsGracefully 宽限等待：运行中任务自然完成、排队触发依次消费
func (e *Executor) waitThreadsGracefully() {
	deadline := time.Now().Add(graceShutdownTime)
	for e.busyCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
}

// busyCount 运行中或排队中的任务数
func (e *Executor) busyCount() int {
	e.threadsMu.Lock()
	defer e.threadsMu.Unlock()
	n := 0
	for _, jt := range e.threads {
		if jt.busy() {
			n++
		}
	}
	return n
}

// stopAllThreads 终止全部任务线程
func (e *Executor) stopAllThreads() {
	e.threadsMu.Lock()
	defer e.threadsMu.Unlock()
	for id, jt := range e.threads {
		jt.stop("executor destroy and kill the job.")
		delete(e.threads, id)
	}
}

// waitThreadsTerminated 限时等待全部任务线程退出
func (e *Executor) waitThreadsTerminated() {
	done := make(chan struct{})
	go func() {
		e.threadsWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(forceShutdownTime):
		logError("graceful shutdown timeout, some job threads are still running")
	}
}

// registryAddress 注册到调度中心的执行器地址
func (e *Executor) registryAddress() string {
	if e.opts.Address != "" {
		return strings.TrimSuffix(e.opts.Address, "/")
	}
	return "http://" + e.opts.ExecutorIP + ":" + strconv.Itoa(e.opts.ExecutorPort)
}

// ---------------------- 入站 Endpoint（对齐 3.5.0 ExecutorBiz） ----------------------

// checkAuth 入站鉴权（对齐 3.5.0 EmbedHttpServerHandler）：
// 配置了 AccessToken 时，请求必须携带 XXL-JOB-ACCESS-TOKEN 与 XXL-JOB-APPNAME
// 两个 Header 且取值完全匹配（3.5.0 调度中心恒发双 Header）；
// 未配置 AccessToken 时跳过校验（启动时会有告警日志）
func (e *Executor) checkAuth(r *http.Request) bool {
	if e.opts.AccessToken == "" {
		return true
	}
	// 常量时间比较，避免时序侧信道
	tokenOK := subtle.ConstantTimeCompare([]byte(r.Header.Get(HeaderAccessToken)), []byte(e.opts.AccessToken)) == 1
	nameOK := subtle.ConstantTimeCompare([]byte(r.Header.Get(HeaderAppname)), []byte(e.opts.AppName)) == 1
	return tokenOK && nameOK
}

func (e *Executor) triggerEndpoint(w http.ResponseWriter, r *http.Request) {
	if !e.checkAuth(r) {
		writeJSON(w, respFail("invalid request, accessToken or appname invalid."))
		return
	}
	req := &TriggerRequest{}
	if err := readJSON(w, r, req); err != nil {
		writeJSON(w, respFail("invalid request, request body error: "+err.Error()))
		return
	}
	logInfo("trigger job, jobId:%d handler:%s logId:%d blockStrategy:%s",
		req.JobID, req.ExecutorHandler, req.LogID, req.ExecutorBlockStrategy)
	writeJSON(w, e.dispatchTrigger(req))
}

func (e *Executor) killEndpoint(w http.ResponseWriter, r *http.Request) {
	if !e.checkAuth(r) {
		writeJSON(w, respFail("invalid request, accessToken or appname invalid."))
		return
	}
	req := &KillRequest{}
	if err := readJSON(w, r, req); err != nil {
		writeJSON(w, respFail("invalid request, request body error: "+err.Error()))
		return
	}

	// 仅当该任务存在运行中或排队中的触发时，终止才返回成功。
	// 说明：调度中心 logKill 收到 200 后会把对应日志强制改写为"人为操作，主动终止"，
	// 若任务已结束仍返回成功，会把已成功的日志错误地改成失败；因此无活可终止时返回失败
	//（与 Java 端"kill 永远成功"不同，属有意优化）。
	e.threadsMu.Lock()
	jt := e.threads[req.JobID]
	if jt == nil || !jt.busy() {
		e.threadsMu.Unlock()
		writeJSON(w, respFail("job thread is not running or has no trigger queue."))
		return
	}
	delete(e.threads, req.JobID)
	jt.stop("scheduling center kill job.")
	e.threadsMu.Unlock()

	writeJSON(w, respOK())
}

func (e *Executor) logEndpoint(w http.ResponseWriter, r *http.Request) {
	if !e.checkAuth(r) {
		writeJSON(w, &LogResponse{Code: FailureCode, Msg: "invalid request, accessToken or appname invalid."})
		return
	}
	req := &LogRequest{}
	if err := readJSON(w, r, req); err != nil {
		writeJSON(w, &LogResponse{Code: FailureCode, Msg: "invalid request, request body error: " + err.Error()})
		return
	}

	// 1. 自定义查询处理器优先
	e.handlerMu.RLock()
	h := e.logHandler
	e.handlerMu.RUnlock()
	if h != nil {
		writeJSON(w, h(req))
		return
	}

	// 2. 内置文件日志实现自带读取能力
	if q, ok := e.opts.JobLogger.(interface {
		query(*LogRequest) *LogResponse
	}); ok {
		writeJSON(w, q.query(req))
		return
	}

	// 3. 其他实现返回备注
	// 首行请求回显一条备注供页面展示（ToLineNum 必须 >= FromLineNum，否则前端按"已到行尾"丢弃内容）；
	// 后续请求返回空内容并标记结束，让页面停止轮询且不重复追加
	from := req.FromLineNum
	if from == 1 {
		writeJSON(w, &LogResponse{Code: SuccessCode, Data: LogData{
			FromLineNum: from,
			ToLineNum:   from,
			IsEnd:       true,
			LogContent:  "Task logs are emitted to console or a custom logging system; please query by log_id in that system.",
		}})
		return
	}
	writeJSON(w, &LogResponse{Code: SuccessCode, Data: LogData{
		FromLineNum: from,
		IsEnd:       true,
	}})
}

func (e *Executor) beatEndpoint(w http.ResponseWriter, r *http.Request) {
	if !e.checkAuth(r) {
		writeJSON(w, respFail("invalid request, accessToken or appname invalid."))
		return
	}
	writeJSON(w, respOK())
}

func (e *Executor) idleBeatEndpoint(w http.ResponseWriter, r *http.Request) {
	if !e.checkAuth(r) {
		writeJSON(w, respFail("invalid request, accessToken or appname invalid."))
		return
	}
	req := &IdleBeatRequest{}
	if err := readJSON(w, r, req); err != nil {
		writeJSON(w, respFail("invalid request, request body error: "+err.Error()))
		return
	}
	e.threadsMu.Lock()
	jt := e.threads[req.JobID]
	busy := jt != nil && jt.busy()
	e.threadsMu.Unlock()
	if busy {
		writeJSON(w, respFail("job thread is running or has trigger queue."))
		return
	}
	writeJSON(w, respOK())
}

// dispatchTrigger 触发调度（对齐 3.5.0 ExecutorBizImpl.trigger）：
// 按阻塞处理策略决定入队/拒绝/覆盖，未配置时按单机串行处理（对齐调度中心默认值）
func (e *Executor) dispatchTrigger(req *TriggerRequest) *Response {
	e.handlerMu.RLock()
	fn := e.handlers[req.ExecutorHandler]
	e.handlerMu.RUnlock()
	if fn == nil {
		return respFail("job handler [" + req.ExecutorHandler + "] not found.")
	}

	e.threadsMu.Lock()
	defer e.threadsMu.Unlock()

	jt := e.threads[req.JobID]
	// 调度中心修改了任务 JobHandler：终止旧线程并重建，避免旧线程继续执行旧函数
	//（对齐 Java 端 "change jobhandler, and terminate the old job thread." 语义）
	if jt != nil && jt.handlerName != req.ExecutorHandler {
		jt.stop("change jobhandler, and terminate the old job thread.")
		delete(e.threads, req.JobID)
		jt = nil
	}
	if jt != nil && jt.busy() {
		switch req.ExecutorBlockStrategy {
		case BlockDiscardLater:
			// 丢弃后续调度：任务忙碌即拒绝本次触发
			return respFail("block strategy effect：" + BlockDiscardLater)
		case BlockCoverEarly:
			// 覆盖之前调度：终止运行中任务及其排队触发，本次触发立即执行
			jt.stop("block strategy effect：" + BlockCoverEarly)
			delete(e.threads, req.JobID)
			jt = nil
		default:
			// 单机串行（默认）：进入队列排队执行
		}
	}
	if jt == nil {
		jt = newJobThread(e, req.JobID, req.ExecutorHandler, fn)
		e.threads[req.JobID] = jt
	}
	if err := jt.push(req); err != nil {
		return respFail(err.Error())
	}
	return respOK()
}
