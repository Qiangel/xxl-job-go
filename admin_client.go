package xxl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// ---------------------- 调度中心 HTTP 客户端 ----------------------

// postToAdmins 依次向所有调度中心地址发送请求，任一成功即返回；
// 全部失败返回最后一个错误（多地址部署天然容灾）
func (e *Executor) postToAdmins(action string, body []byte) ([]byte, error) {
	lastErr := errors.New("no admin address configured")
	for _, base := range e.opts.AdminAddresses {
		data, err := e.postAdmin(base+action, body)
		if err == nil {
			return data, nil
		}
		lastErr = err
		logError("admin request %s%s error: %v", base, action, err)
	}
	return nil, lastErr
}

// postAdmin 单地址请求并校验统一响应码
func (e *Executor) postAdmin(url string, body []byte) ([]byte, error) {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json;charset=UTF-8")
	// 双 Header 恒发：3.5.0 调度中心按 accessToken + appname 双重校验，缺一即拒
	req.Header.Set(HeaderAccessToken, e.opts.AccessToken)
	req.Header.Set(HeaderAppname, e.opts.AppName)

	resp, err := e.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var ret Response
	if err := json.Unmarshal(data, &ret); err != nil {
		return nil, fmt.Errorf("invalid admin response: %w", err)
	}
	if ret.Code != SuccessCode {
		return nil, fmt.Errorf("admin response code %d, msg: %s", ret.Code, ret.Msg)
	}
	return data, nil
}

// ---------------------- 注册心跳 ----------------------

// startRegistry 启动注册心跳循环
func (e *Executor) startRegistry() {
	e.registryWG.Add(1)
	go e.registryLoop()
}

func (e *Executor) registryLoop() {
	defer e.registryWG.Done()

	timer := time.NewTimer(0) // 首次立即注册
	defer timer.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-timer.C:
		}
		e.registry()
		timer.Reset(e.opts.RegistryInterval)
	}
}

// registry 注册执行器地址到调度中心（心跳保活）
func (e *Executor) registry() {
	body, err := json.Marshal(e.registryParam())
	if err != nil {
		logError("marshal registry request error: %v", err)
		return
	}
	if _, err := e.postToAdmins("/registry", body); err != nil {
		logError("executor registry error: %v", err)
		return
	}
	logInfo("executor registry success, address: %s", e.registryAddress())
}

// registryRemove 停机时摘除注册（尽力而为）
func (e *Executor) registryRemove() {
	body, err := json.Marshal(e.registryParam())
	if err != nil {
		logError("marshal registry remove request error: %v", err)
		return
	}
	if _, err := e.postToAdmins("/registryRemove", body); err != nil {
		logError("executor registry remove error: %v", err)
		return
	}
	logInfo("executor registry removed, address: %s", e.registryAddress())
}

func (e *Executor) registryParam() *RegistryRequest {
	return &RegistryRequest{
		RegistryGroup: RegistryGroup,
		RegistryKey:   e.opts.AppName,
		RegistryValue: e.registryAddress(),
	}
}
