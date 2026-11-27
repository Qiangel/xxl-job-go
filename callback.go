package xxl

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// callbackDispatcher 异步回调派发器：
// 任务结果先入内存队列，由独立 goroutine 回调调度中心，任务线程不被网络 IO 阻塞；
// 送达失败落盘（CallbackDir），由重试协程周期补发，进程重启后自动续传
type callbackDispatcher struct {
	executor *Executor
	queue    chan *CallbackData
	stopCh   chan struct{}
	stopOnce sync.Once
	mu       sync.RWMutex
	closed   bool
	wg       sync.WaitGroup
}

// startCallbacks 启动回调派发（发送 + 重试两个协程），幂等
func (e *Executor) startCallbacks() {
	if e.callbacks != nil {
		return
	}
	e.callbacks = &callbackDispatcher{
		executor: e,
		queue:    make(chan *CallbackData, callbackQueueSize),
		stopCh:   make(chan struct{}),
	}
	e.callbacks.wg.Add(2)
	go e.callbacks.sendLoop()
	go e.callbacks.retryLoop()
}

// stopCallbacks 停止回调派发：刷完内存队列（发送失败的落盘）后返回，幂等
func (e *Executor) stopCallbacks() {
	if e.callbacks == nil {
		return
	}
	e.callbacks.stop()
}

// pushCallback 投递回调（异步不阻塞任务线程）；
// 内存队列满或派发器已停止时落盘，等待下次启动续传；
// 备注统一截断到 maxHandleMsgLen（对齐 Java 端，防超大消息膨胀内存与调度中心存储）
func (e *Executor) pushCallback(data *CallbackData) {
	data.HandleMsg = truncateMsg(data.HandleMsg)
	if d := e.callbacks; d != nil && d.enqueue(data) {
		return
	}
	e.saveCallback([]CallbackData{*data})
}

// enqueue 入队，返回 false 表示派发器已停止或队列已满（调用方应改为落盘）
func (d *callbackDispatcher) enqueue(data *CallbackData) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return false
	}
	select {
	case d.queue <- data:
		return true
	default:
		return false
	}
}

// stop 停止派发（幂等）：标记关闭 → 通知发送/重试循环退出 → 等待退出
func (d *callbackDispatcher) stop() {
	d.stopOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		close(d.stopCh)
	})
	d.wg.Wait()
}

// sendLoop 回调发送循环
func (d *callbackDispatcher) sendLoop() {
	defer d.wg.Done()
	for {
		select {
		case <-d.stopCh:
			// 停机：刷完队列后退出（发送失败的由 send 落盘）
			for {
				select {
				case data := <-d.queue:
					d.send(data)
				default:
					return
				}
			}
		case data := <-d.queue:
			d.send(data)
		}
	}
}

// send 单条回调，失败落盘等待重试
func (d *callbackDispatcher) send(data *CallbackData) {
	body, err := json.Marshal(&CallbackRequest{CallbackList: []CallbackData{*data}})
	if err != nil {
		logError("marshal callback request error: %v", err)
		return
	}
	if _, err := d.executor.postToAdmins("/callback", body); err == nil {
		logInfo("callback success, logId:%d handleCode:%d", data.LogID, data.HandleCode)
		return
	}
	d.executor.saveCallback([]CallbackData{*data})
}

// retryLoop 落盘回调重试循环：启动时立即补发一轮，之后按周期重试
func (d *callbackDispatcher) retryLoop() {
	defer d.wg.Done()

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-d.stopCh:
			return
		case <-timer.C:
		}
		d.executor.retryCallbacks()
		timer.Reset(d.executor.opts.CallbackRetryInterval)
	}
}

// callbackStore 失败回调落盘存储：文件内容为 CallbackData 数组 JSON，
// 文件名取内容 md5（同内容天然去重），送达成功后删除
type callbackStore struct {
	dir string
}

func newCallbackStore(dir string) *callbackStore {
	return &callbackStore{dir: dir}
}

func (s *callbackStore) save(list []CallbackData) error {
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("xxl-job-callback-%x.log", md5.Sum(data))
	return os.WriteFile(filepath.Join(s.dir, name), data, 0o600)
}

// loadAll 加载全部落盘回调，返回内容与对应文件路径
func (s *callbackStore) loadAll() (lists [][]CallbackData, paths []string) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, nil
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
			continue
		}
		path := filepath.Join(s.dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var list []CallbackData
		if err := json.Unmarshal(data, &list); err != nil {
			_ = os.Remove(path) // 无法解析的残留文件直接清理
			continue
		}
		lists = append(lists, list)
		paths = append(paths, path)
	}
	return lists, paths
}

// saveCallback 回调落盘
func (e *Executor) saveCallback(list []CallbackData) {
	if err := e.callbackStore.save(list); err != nil {
		logError("persist callback error: %v", err)
		return
	}
	for _, data := range list {
		logError("callback persist to disk for retry, logId:%d", data.LogID)
	}
}

// retryCallbacks 补发落盘回调，送达成功后删除对应文件
func (e *Executor) retryCallbacks() {
	lists, paths := e.callbackStore.loadAll()
	for i, list := range lists {
		body, err := json.Marshal(&CallbackRequest{CallbackList: list})
		if err != nil {
			continue
		}
		if _, err := e.postToAdmins("/callback", body); err != nil {
			logError("callback retry error: %v", err)
			continue
		}
		_ = os.Remove(paths[i])
		logInfo("callback retry success, file: %s", filepath.Base(paths[i]))
	}
}
