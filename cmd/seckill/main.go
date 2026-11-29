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
	defer func() { _ = logger.Sync() }()

	store, err := redisrepo.New(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		logger.Fatal("connect redis", zap.Error(err))
	}
	defer func() { _ = store.Close() }()

	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		logger.Fatal("connect kafka", zap.Error(err))
	}
	defer func() { _ = producer.Close() }()

	svc := service.NewSeckillService(store, producer, cfg.KafkaTopic)
	lim := limiter.NewIPLimiter(rate.Limit(cfg.RateLimit), cfg.Burst, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("POST /api/seckill", lim.Middleware(observability.Metrics(handler.SecKill(svc))))
	mux.Handle("GET /api/stock", observability.Metrics(handler.Stock(svc)))

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("seckill server started", zap.String("addr", cfg.Addr))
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
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("seckill server stopped")
}
