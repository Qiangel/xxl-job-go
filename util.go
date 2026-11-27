package xxl

import (
	"encoding/json"
	"io"
	"net/http"
	"unicode/utf8"
)

// respOK 成功响应
func respOK() *Response {
	return &Response{Code: SuccessCode}
}

// respFail 失败响应
func respFail(msg string) *Response {
	return &Response{Code: FailureCode, Msg: msg}
}

// readJSON 读取并解析入站 JSON 请求体（限制请求体大小，防恶意大包）
func readJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)
	defer r.Body.Close()
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

// writeJSON 序列化并写出 JSON 响应
func writeJSON(w http.ResponseWriter, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "marshal response error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json;charset=UTF-8")
	_, _ = w.Write(data)
}

// truncateMsg 截断超长回调备注（字节长度上限，避免切断 UTF-8 字符）
func truncateMsg(msg string) string {
	if len(msg) <= maxHandleMsgLen {
		return msg
	}
	end := maxHandleMsgLen
	for end > 0 && !utf8.RuneStart(msg[end]) {
		end--
	}
	return msg[:end] + "...(truncated)"
}
