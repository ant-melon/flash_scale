// Package observability 提供 HTTP 维度的 Prometheus 指标中间件。
package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// 两个变量放在包级var，全局只初始化一次，不要在handler里面重复创建指标（非常耗资源）
var (
	// CounterVec：带标签的计数器（Counter），Counter只能递增，不会减少，服务重启归零
	// promaauto：自动注册到默认的prometer registry，不用手动MustRegister
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total", // 指标名称
		Help: "Total number of HTTP requests.",
	}, []string{"path", "code"}) // 指标标签label：path：请求路径，code：http请求状态码

	// HistogramVec：带标签的直方图（Histogram），用于统计请求持续时间、响应大小等分布情况
	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency in seconds.",
		Buckets: prometheus.DefBuckets, // 默认的直方图桶,[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] 单位秒
	}, []string{"path"})
)

// 这是装饰器模式，包装原生的http.ResponseWriter，增加记录状态码的功能
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	// 原生ResponseWriter写完状态码之后，外部拿不到它返回的statusCode
	// 我们重写WriterHeader方法，把状态码保存到status字段，供外部使用
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Metrics 统计请求数、状态码与耗时。
func Metrics(next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// 创建包装器rec，接管w
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		// 交给下一个handler执行（限流->秒杀handler）
		// 执行后面的业务流程，阻塞等待业务处理完成
		next.ServeHTTP(rec, r)

		// 业务执行完之后，统计指标
		// Inc():计数器+1，打上path、code标签
		requestsTotal.WithLabelValues(r.URL.Path, strconv.Itoa(rec.status)).Inc()
		// Observe(耗时):把本次耗时丢进直方图
		requestDuration.WithLabelValues(r.URL.Path).Observe(time.Since(start).Seconds())
	}
}
