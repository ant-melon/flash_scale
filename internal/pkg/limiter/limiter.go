// Package limiter 提供基于客户端 IP 的令牌桶限流中间件。
package limiter

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type visitor struct {
	limiter  *rate.Limiter //令牌桶
	lastSeen time.Time
}

// IPLimiter 按客户端 IP 维护独立令牌桶，并定期清理长期不活跃的桶。
type IPLimiter struct {
	mu       sync.Mutex // 互斥锁，保护visitors map （map并发读不安全）
	visitors map[string]*visitor
	limit    rate.Limit    // 每秒生成令牌速率
	burst    int           // 令牌桶容量，允许突发请求数
	idleTTL  time.Duration // IP空闲超时时间，超过这个时间就清理
	stop     chan struct{} // 停止信号：外部通知清理协程退出
	done     chan struct{} // 完成信号：清理协程退出后通知外部
}

// NewIPLimiter 创建限流器并启动后台清理协程；调用 Close 可让其明确退出。
func NewIPLimiter(limit rate.Limit, burst int, cleanupInterval time.Duration) *IPLimiter {
	l := &IPLimiter{
		visitors: make(map[string]*visitor), // key: IP，value: visitor（每个IP独立的令牌桶）
		limit:    limit,                     // 速率，每秒允许多少个请求
		burst:    burst,                     // 桶大小，最多允许突发多少个请求
		idleTTL:  3 * cleanupInterval,       // 空闲过期时间为清理间隔的3倍，IP空闲超时时间，如果某个IP超过这个时长没有请求，就会被清理掉，释放内存
		stop:     make(chan struct{}),       // 用来发停止信号，通知清理协程退出，避免后台协程泄漏
		done:     make(chan struct{}),       // 清理协程退出完成后，往这个chan发信号，通知调用方
	}
	go l.cleanup(cleanupInterval) // 启动后台goroutine，定期清理长期不活跃的令牌桶
	return l
}

// Allow 判断指定 key 是否获得一个令牌。
func (l *IPLimiter) Allow(key string) bool {
	l.mu.Lock() // 加锁，保护visitors map
	defer l.mu.Unlock()

	v, ok := l.visitors[key]
	if !ok { // 如果不存在，就创建一个新的visitor（令牌桶）
		v = &visitor{limiter: rate.NewLimiter(l.limit, l.burst)}
		l.visitors[key] = v
	}
	v.lastSeen = time.Now() // 更新最后访问时间
	return v.limiter.Allow()
}

// Middleware 将限流包装为 HTTP 中间件。
func (l *IPLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !l.Allow(ClientIP(r)) {
			w.Header().Set("Retry-After", "1") // 设置 Retry-After 头部，告诉客户端多久后可以重试
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Close 停止后台清理协程并等待其退出，避免 goroutine 泄漏。
func (l *IPLimiter) Close() {
	close(l.stop) // 发信号通知cleanup协程退出
	<-l.done      // 阻塞等待清理cleanup协程退出完成，避免 goroutine 泄漏，实现优雅关闭
}

func (l *IPLimiter) cleanup(interval time.Duration) {
	defer close(l.done) // 协程退出前，关闭done通道，唤醒Close里的等待<-l.done
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.mu.Lock()
			for key, v := range l.visitors {
				if time.Since(v.lastSeen) > l.idleTTL {
					delete(l.visitors, key)
				}
			}
			l.mu.Unlock()
		case <-l.stop: // Close函数被调用之后，stop被唤醒，退出cleanup协程
			return
		}
	}
}

// ClientIP 从 X-Forwarded-For / X-Real-IP 或 RemoteAddr 中提取客户端 IP。
func ClientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		// 取第一个IP（最原始客户端）；XFF格式：真实IP，代理1，代理2
		if i := strings.IndexByte(xff, ','); i >= 0 {
			return strings.TrimSpace(xff[:i])
		}
		return strings.TrimSpace(xff)
	}
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return strings.TrimSpace(xri)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
