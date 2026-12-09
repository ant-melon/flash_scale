// Command seckill 提供秒杀 HTTP API。
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"flash-sale/internal/config"
	"flash-sale/internal/handler"
	"flash-sale/internal/pkg/kafka"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/observability"
	redisrepo "flash-sale/internal/repository/redis"
	"flash-sale/internal/service"
)

func main() {
	cfg := config.Load()
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }() // 程序退出前把缓冲区里的日志写出去

	// redis
	store, err := redisrepo.New(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		// 打印日志直接os.Exit(1)，不会执行defer语句。因为redis是基础服务，没有它整个服务无法运行
		// 启动阶段连不上Redis直接退出，不启动服务
		logger.Fatal("connect redis", zap.Error(err))
	}
	defer func() { _ = store.Close() }()

	// 初始话库存：只在配置了INIT_STOCK且大于0时执行
	// InitStock内部只在键不存在时写入，所以活动进行中重启服务也不会重置库存
	if cfg.InitStock > 0 {
		if err := store.InitStock(context.Background(), cfg.ActivityID, cfg.InitStock); err != nil {
			logger.Fatal("init stock", zap.Error(err))
		}
		logger.Info("stock initialized",
			zap.String("activity_id", cfg.ActivityID),
			zap.Int("stock", cfg.InitStock),
		)
	}

	// kafka，创建生产者是重操作，不要每次发消息都NewProducer，全局只创建一个实例复用
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		logger.Fatal("connect kafka", zap.Error(err))
	}
	defer func() { _ = producer.Close() }()

	svc := service.NewSeckillService(store, producer, cfg.KafkaTopic)
	lim := limiter.NewIPLimiter(rate.Limit(cfg.RateLimit), cfg.Burst, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux() // Go原生多路复用器，简单路由，没有gin、echo，标准库http
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	// Prometheus指标接口，暴露监控数据：QPS、耗时、错误数、库存等，Prometheus定时拉取，Graphana画图
	mux.Handle("GET /metrics", promhttp.Handler())
	// observability.Metrics是自定义中间件，记录QPS、耗时、错误数
	// 先过限流，再过指标，最后进业务
	// TODO 被限流的请求不计入指标。修复方法；把两层顺序对调
	mux.Handle("POST /api/seckill", lim.Middleware(observability.Metrics(handler.SecKill(svc))))
	mux.Handle("GET /api/stock", observability.Metrics(handler.Stock(svc)))

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,  // 读取请求头超时最长5s，防止恶意连接，只发一点点header卡住服务
		ReadTimeout:       10 * time.Second, // 读取整个request body最长10s
		WriteTimeout:      10 * time.Second, // 写响应最长10s
		IdleTimeout:       60 * time.Second, // 长连接空闲超时，60s没新请求就断开连接
	}

	// 通道带一个位置的缓冲，协程发送错误后不会因为没被接收而卡住
	errCh := make(chan error, 1)
	go func() {
		logger.Info("seckill server started", zap.String("addr", cfg.Addr))
		// http.ErrServerClosed是http.Server内部关闭时返回的错误，不是真正的故障
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		logger.Fatal("server failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// Shutdown会停止接收新请求，等正在处理的请求做完，最多等ShutdownTimeout时间
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("seckill server stopped")
}
