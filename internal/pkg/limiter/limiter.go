// Package limiter 提供基于客户端 IP 的令牌桶限流中间件。
package limiter

import (
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type visitor struct {
	limiter  *rate.Limiter //令牌桶，rate.Limiter自己是并发安全的，不需要加锁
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
		stop:     make(chan struct{}),       // 用来发停止信号，通知清理协程退出，避免后台协程泄漏，chan struct{}是Go里表示【信号】的惯用写法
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
	v.lastSeen = time.Now()  // 更新最后访问时间，这里能直接改map里的对象，因为值类型是*visitor指针。如果map存的是visitor值类型，这一行改的只是一份副本，过期清理就会失效
	return v.limiter.Allow() // 取一个令牌，有就返回true并取走，没有就立即返回false。rate.Limiter 自己是并发安全的，所以 55 行其实不需要在锁里执行。现在放在锁里，结果是所有 IP 的请求都排队等同一把锁。目前流量下没有问题，但它是这个限流器的吞吐上限。
}

// Middleware 将限流包装为 HTTP 中间件。
func (l *IPLimiter) Middleware(next http.Handler) http.Handler {
	// 返回了一个匿名函数，记住了外面的l和next。这就是中间件的全部原理：一个记住了下一层的函数
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !l.Allow(ClientIP(r)) {
			// 设置 Retry-After 头部，告诉客户端多久后可以重试。注意，这个头部是 HTTP/1.1 规范里规定的，不是 Go 的 HTTP 库规定的。
			w.Header().Set("Retry-After", "1")
			// 429状态码，响应头必须在这之前设置
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Close 停止后台清理协程并等待其退出，避免 goroutine 泄漏。
// TODO：调用两次会导致 panic，需要改进。
func (l *IPLimiter) Close() {
	close(l.stop) // 发信号通知cleanup协程退出
	<-l.done      // 阻塞等待清理cleanup协程退出完成，避免 goroutine 泄漏，实现优雅关闭
}

func (l *IPLimiter) cleanup(interval time.Duration) {
	defer close(l.done) // 协程退出前，关闭done通道，唤醒Close里的等待<-l.done
	// 每隔interval往通道（ticker.C）里发一个信号。每隔interval时间”叫醒“一次cleanup协程
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C: // ticker.C通道收到信号，执行清理
			l.mu.Lock() // 加锁，防止Allow同时在写map
			for key, v := range l.visitors {
				if time.Since(v.lastSeen) > l.idleTTL {
					delete(l.visitors, key) // 在range遍历map的过程中删除元素，在Go里是允许的
				}
			}
			l.mu.Unlock()
		case <-l.stop: // Close函数被调用之后，stop被唤醒，退出cleanup协程
			return
		}
	}
}

// trustProxyHeaders 表示服务前面是否有会写入 X-Forwarded-For 的可信代理。
// 默认关闭：只相信连接对端地址，客户端无法伪造。经 Ingress 等代理暴露时设 TRUST_PROXY=true。
var trustProxyHeaders = os.Getenv("TRUST_PROXY") == "true"

// ClientIP 提取客户端 IP。
// 只有存在可信代理时才读取 X-Forwarded-For，并且只取最后一个：
// 它由离服务最近的代理写入，前面的内容客户端可以伪造。
// ClientIP 从 X-Forwarded-For / X-Real-IP 或 RemoteAddr 中提取客户端 IP。
func ClientIP(r *http.Request) string {
	if trustProxyHeaders {
		// XFF是一个逗号分隔的链，每经过一个代理就追加一个IP
	    parts := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
		if last := strings.TrimSpace(parts[len(parts)-1]); last != "" {
		    return last
		}
	}
	// 直接解析连接对端的地址。"1.2.3.4:5678"会被拆成主机和端口,_表示不需要端口
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
