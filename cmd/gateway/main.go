// Command gateway 提供统一入口：IP 限流 + 反向代理。
package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zeromicro/go-zero/core/discov"
	"github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/zrpc"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"flash-sale/internal/config"
	"flash-sale/internal/pkg/limiter"
	"flash-sale/internal/pkg/response"
	"flash-sale/order"
)

func main() {
	cfg := config.Load()
	if endpoint := os.Getenv("OTLP_ENDPOINT"); endpoint != "" {
		trace.StartAgent(trace.Config{
			Name:     "gateway",
			Endpoint: endpoint,
			Sampler:  1.0,
			Batcher:  "otlpgrpc",
		})
		defer trace.StopAgent()
	}
	target := env("SECKILL_TARGET", "http://127.0.0.1:8080")
	upstream, err := url.Parse(target)
	if err != nil {
		panic(err)
	}

	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer func() { _ = logger.Sync() }()

	// 服务发现三种模式（同一份代码，环境变量切换）：
	//   dns    —— 默认。K8s Headless Service / Docker Compose 内置 DNS，P2C 负载均衡。
	//   etcd   —— 本地学习租约注册与 Watch 发现。
	//   static —— CI/单测直连单个实例，零依赖。
	rpcConf := newRPCClientConf()
	rpcClient := zrpc.MustNewClient(rpcConf)
	orderClient := order.NewOrderQueryClient(rpcClient.Conn())

	proxy := httputil.NewSingleHostReverseProxy(upstream)
	lim := limiter.NewIPLimiter(rate.Limit(cfg.RateLimit), cfg.Burst, time.Minute)
	defer lim.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.Handle("GET /api/order", lim.Middleware(orderHandler(logger, orderClient)))
	mux.Handle("/", lim.Middleware(proxy))

	addr := env("GATEWAY_ADDR", ":8000")
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("gateway started", zap.String("addr", addr), zap.String("upstream", target))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		logger.Fatal("gateway failed", zap.Error(err))
	case <-sigCh:
		logger.Info("shutdown signal received")
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
	}
	logger.Info("gateway stopped")
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// newRPCClientConf 按 ORDER_QUERY_DISCOVERY 选择服务发现模式。
// 默认 dns：Headless Service 的 A 记录返回全部 Pod IP，go-zrpc 用 P2C+EWMA 选实例。
func newRPCClientConf() zrpc.RpcClientConf {
	conf := zrpc.RpcClientConf{Timeout: 2000}
	switch env("ORDER_QUERY_DISCOVERY", "dns") {
	case "etcd":
		conf.Etcd = discov.EtcdConf{
			Hosts: etcdHosts(),
			Key:   env("ORDER_QUERY_ETCD_KEY", "order.rpc"),
		}
	case "static":
		conf.Endpoints = []string{env("ORDER_QUERY_ENDPOINT", "127.0.0.1:9000")}
	default:
		// dns:/// 让 gRPC 解析器查 A 记录；Compose 用服务名，K8s 用 FQDN。
		conf.Target = env("ORDER_QUERY_TARGET", "dns:///orderquery:9000")
	}
	return conf
}

func etcdHosts() []string {
	raw := env("ETCD_HOSTS", "127.0.0.1:2379")
	parts := strings.Split(raw, ",")
	hosts := make([]string, 0, len(parts))
	for _, h := range parts {
		if h = strings.TrimSpace(h); h != "" {
			hosts = append(hosts, h)
		}
	}
	return hosts
}

// orderHandler 把 gRPC 的 GetOrder 映射为 HTTP 响应。
// ctx 来自 r.Context()，超时由客户端 RpcClientConf.Timeout 控制。
func orderHandler(logger *zap.Logger, client order.OrderQueryClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		orderID := r.URL.Query().Get("order_id")
		if orderID == "" {
			response.Fail(w, http.StatusBadRequest, 400, "missing order_id")
			return
		}
		resp, err := client.GetOrder(r.Context(), &order.GetOrderReq{OrderId: orderID})
		if err != nil {
			switch status.Code(err) {
			case codes.NotFound:
				response.Fail(w, http.StatusOK, -3, "order not found")
			case codes.DeadlineExceeded:
				logger.Warn("order query timeout", zap.String("order_id", orderID))
				response.Fail(w, http.StatusGatewayTimeout, 504, "query timeout")
			default:
				logger.Error("order query failed", zap.String("order_id", orderID), zap.Error(err))
				response.Fail(w, http.StatusInternalServerError, 500, "internal error")
			}
			return
		}
		response.OK(w, map[string]any{
			"order_id":    resp.GetOrderId(),
			"activity_id": resp.GetActivityId(),
			"user_id":     resp.GetUserId(),
			"quantity":    resp.GetQuantity(),
			"status":      resp.GetStatus(),
			"created_at":  resp.GetCreatedAt(),
		})
	}
}
