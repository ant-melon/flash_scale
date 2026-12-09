package limiter

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestIPLimiter_SpoofedXFFCannotBypasses(t *testing.T) {
	l := NewIPLimiter(1, 1, time.Hour) // 每秒1个令牌，桶容量1
	defer l.Close()

	allow := func(xff string) bool {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.RemoteAddr = "203.0.113.9:1234" // 始终是同一个真实客户端
		if xff != "" {
			r.Header.Set("X-Forwarded-For", xff)
		}
		return l.Allow(ClientIP(r))
	}

	if !allow("") {
		t.Fatal("第一次请求应该通过")
	}
	if allow("") {
		t.Fatal("同一 IP 紧接着的第二次请求应该被限流")
	}
	if allow("198.51.100.1") {
		t.Fatal("伪造 X-Forwarded-For 后绕过了限流")
	}
}

func TestClientIP_TrustedProxyUsesLastForwardedFor(t *testing.T) {
	old := trustProxyHeaders
	trustProxyHeaders = true
	defer func() { trustProxyHeaders = old }()

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "10.0.0.5:54321"                              // 代理的地址
	r.Header.Set("X-Forwarded-For", "198.51.100.1, 203.0.113.9") // 最后一个由代理写入

	if got := ClientIP(r); got != "203.0.113.9" {
		t.Fatalf("ClientIP() = %q, want 203.0.113.9", got)
	}
}

