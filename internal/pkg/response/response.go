// Package response 提供统一的 JSON 响应结构。
package response

import (
	"encoding/json"
	"net/http"
)

// Resp 是所有 HTTP 接口统一的响应体。
type Resp struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"` // omitempty：如果Data是nil，序列化的时候不会出现这个字段。any是interface{}的别名，表示任意类型。
}

// JSON 写入 JSON 响应。
func JSON(w http.ResponseWriter, status, code int, message string, data any) {
	// 设置响应头。必须在设置状态码之前
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status) // http状态码
	_ = json.NewEncoder(w).Encode(Resp{Code: code, Message: message, Data: data})
}

// OK 返回成功响应。
func OK(w http.ResponseWriter, data any) {
	JSON(w, http.StatusOK, 0, "ok", data)
}

// Fail 返回失败响应；message 应保持通用，不泄露内部错误细节。
func Fail(w http.ResponseWriter, status, code int, message string) {
	JSON(w, status, code, message, nil)
}
